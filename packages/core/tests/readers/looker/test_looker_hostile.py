"""Crafted LookML (LP-257.3.2): each file is read, or what cannot be read is said, and none raises
an error the reader does not expect or takes long."""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from lineagepilot_core.readers.looker import fields, liquid, structure, tables
from lineagepilot_core.readers.looker.scan import scan_looker

LIMIT = "the includes and objects are over the reader's limit of work; some models were not read"
LONG_REF = "lp_ref_" + "9" * 5000


def read(root: Path, files: dict[str, str]) -> dict[str, Any]:
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    started = time.monotonic()
    scan = scan_looker(root, root, ["."])
    assert time.monotonic() - started < 10
    return scan


def view_of(scan: dict[str, Any], name: str) -> dict[str, Any]:
    [view] = [v for v in scan["views"] if v["name"] == name and v["models"]]
    return view


def chain(top: str, base: str, extends: str, length: int = 40) -> str:
    """A model and a chain of views, each extending the one before as ``extends`` says."""
    views = [f"view: v0 {{\n  sql_table_name: s.t ;;\n{base}}}\n"]
    for i in range(1, length):
        written = extends.replace("{}", f"v{i - 1}")
        views.append(f"view: v{i} {{\n  extends: [{written}]\n{top}}}\n")
    return "".join(views) + f"explore: v{length - 1} {{}}\n"


class TestPlaceholderNames:
    @pytest.mark.parametrize("name", ["lp_ref_7", LONG_REF])
    def test_a_table_named_as_a_placeholder_is_not_known(self, tmp_path, name):
        scan = read(tmp_path, {"m.model.lkml": f"view: v {{\n  sql_table_name: {name} ;;\n}}\n"})
        [view] = scan["views"]
        assert view["table"]["unknown"] and not view["table"]["reads"]
        [unknown] = scan["unknowns"]
        assert unknown["reason"] == f"sql_table_name: a table is named by {name}"

    @pytest.mark.parametrize("name", ["lp_ref_7", LONG_REF])
    def test_a_column_named_as_a_placeholder_is_that_column(self, tmp_path, name):
        text = (
            "view: v {\n  sql_table_name: s.t ;;\n"
            f"  dimension: d {{ sql: ${{TABLE}}.a + {name} + ${{x}} ;; }}\n"
            "  dimension: x { sql: ${TABLE}.x ;; }\n}\n"
        )
        scan = read(tmp_path, {"v.view.lkml": text})
        [view] = scan["views"]
        reads = {f["name"]: f.get("reads") for f in view["fields"]}
        assert reads["d"] == {"columns": ["a", name], "fields": [[None, "x"]]}
        assert not scan["unknowns"]


class TestMergeGrowth:
    def test_sql_doubled_by_each_extends_is_over_the_limit(self, tmp_path):
        base = "  dimension: d { sql: ${TABLE}.d ;; }\n"
        top = "  dimension: d { sql: ${EXTENDED} + ${EXTENDED} ;; }\n"
        scan = read(tmp_path, {"m.model.lkml": chain(top, base, "{}")})
        assert LIMIT in scan["problems"]

    def test_a_list_doubled_by_each_extends_is_over_the_limit(self, tmp_path):
        base = "  drill_fields: [a, b, c]\n"
        top = "  drill_fields: [EXTENDED*, EXTENDED*]\n"
        scan = read(tmp_path, {"m.model.lkml": chain(top, base, "{}")})
        assert LIMIT in scan["problems"]

    def test_sql_doubled_in_one_block_is_over_the_limit(self, tmp_path):
        doubled = "    sql: ${EXTENDED} + ${EXTENDED} ;;\n" * 60
        text = (
            "view: v {\n  sql_table_name: s.t ;;\n"
            f"  dimension: d {{\n    sql: ${{TABLE}}.d ;;\n{doubled}  }}\n}}\nexplore: v {{}}\n"
        )
        scan = read(tmp_path, {"m.model.lkml": text})
        assert LIMIT in scan["problems"]

    def test_an_object_named_many_times_in_extends_is_extended_once(self, tmp_path):
        base = '  dimension: d {\n    sql: ${TABLE}.d ;;\n    link: { label: "a" url: "u" }\n  }\n'
        scan = read(tmp_path, {"m.model.lkml": chain("", base, ", ".join(["{}"] * 20), 12)})
        assert LIMIT not in scan["problems"]
        fields = {f["name"]: f for f in view_of(scan, "v11")["fields"]}
        assert fields["d"]["reads"] == {"columns": ["d"]}

    def test_a_case_with_many_whens_is_read_in_time(self, tmp_path):
        whens = '      when: { sql: ${TABLE}.a = 1 ;; label: "x" }\n' * 20_000
        text = (
            "view: v {\n  sql_table_name: s.t ;;\n"
            f"  dimension: d {{\n    case: {{\n{whens}    }}\n  }}\n}}\nexplore: v {{}}\n"
        )
        scan = read(tmp_path, {"m.model.lkml": text})
        assert LIMIT not in scan["problems"]

    def test_what_is_merged_is_counted(self, monkeypatch):
        spent: list[int] = []
        base = structure.build(_block("view: v { dimension: d { sql: a ;; } }"), "f.lkml")
        over = structure.build(_block("view: v { dimension: d { sql: ${EXTENDED} ;; } }"), "f.lkml")
        structure.merge(base, over, spent.append)
        assert sum(spent) >= len("${EXTENDED}") + len("a")


class TestFieldSql:
    def test_past_the_cap_it_is_not_parsed(self, tmp_path, monkeypatch):
        monkeypatch.setattr(fields, "MAX_SQL_TOTAL", 30)
        dimensions = "".join(
            f"  dimension: d{i} {{ sql: ${{TABLE}}.a + ${{TABLE}}.b{i} ;; }}\n" for i in range(3)
        )
        text = f"view: v {{\n  sql_table_name: s.t ;;\n{dimensions}}}\n"
        scan = read(tmp_path, {"v.view.lkml": text})
        [view] = scan["views"]
        reads = {f["name"]: f["reads"] for f in view["fields"]}
        assert reads["d0"] == {"columns": ["a", "b0"]}
        assert reads["d1"]["unknown"] and reads["d2"]["unknown"]
        reason = "sql: the workspace has over 0 MB of SQL in its fields, and this was not parsed"
        assert [(u["category"], u["reason"]) for u in scan["unknowns"]] == [("limit", reason)] * 2


class TestTableSql:
    def test_past_the_cap_a_name_with_liquid_is_not_parsed(self, tmp_path, monkeypatch):
        monkeypatch.setattr(tables, "MAX_SQL_TOTAL", 5)
        text = "view: v {\n  sql_table_name: {{ _user_attributes['db'] }}.orders ;;\n}\n"
        scan = read(tmp_path, {"v.view.lkml": text})
        [view] = scan["views"]
        assert view["table"]["unknown"] and not view["table"]["reads"]

    def test_under_the_cap_it_is_read(self, tmp_path):
        text = "view: v {\n  sql_table_name: {{ _user_attributes['db'] }}.orders ;;\n}\n"
        scan = read(tmp_path, {"v.view.lkml": text})
        [view] = scan["views"]
        assert [r["parts"] for r in view["table"]["reads"]] == [[None, None, "orders"]]


def _block(text: str) -> Any:
    from lineagepilot_core.readers.looker.lookml import parse

    [block] = parse(text)
    return block


class TestDashboardExtends:
    def test_a_dashboard_extending_one_many_times_reads_each_field_once(self, tmp_path):
        boards = [
            "- dashboard: d0\n  elements:\n  - name: e\n    model: m\n    explore: v\n"
            "    fields: [v.a, v.b]\n"
        ]
        for i in range(1, 12):
            extends = ", ".join([f"d{i - 1}"] * 20)
            boards.append(f"- dashboard: d{i}\n  extends: [{extends}]\n")
        files = {
            "m.model.lkml": 'include: "*.view"\nexplore: v {}\n',
            "v.view.lkml": "view: v {\n  sql_table_name: s.t ;;\n  dimension: a {}\n"
            "  dimension: b {}\n}\n",
            "d.dashboard.lookml": "".join(boards),
        }
        scan = read(tmp_path, files)
        [top] = [d for d in scan["dashboards"] if d["name"] == "d11"]
        assert sorted((r["view"], r["field"]) for r in top["reads"]) == [("v", "a"), ("v", "b")]


_LIQUID_PIECES = list(" \n{}%-|'\"") + [
    "{%",
    "%}",
    "{{",
    "}}",
    "if ",
    "endif",
    "condition ",
    "endcondition",
    "_filters['a.b']",
    "| sql_quote",
    "${a}",
    "raw",
    "endraw",
]


@settings(max_examples=300, deadline=None)
@given(st.lists(st.sampled_from(_LIQUID_PIECES), max_size=120).map("".join) | st.text(max_size=200))
def test_any_liquid_is_read(text):
    template = liquid.read(text)
    assert isinstance(template.text, str)
