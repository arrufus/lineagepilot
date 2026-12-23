"""Includes, extends and refinements, resolved as Looker's reference says (task 9.2).

Each test writes a small LookML project and reads it as the reader does, through ``scan_looker``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from lineagepilot_core.readers.looker import lookml, structure
from lineagepilot_core.readers.looker.scan import scan_looker
from lineagepilot_core.readers.looker.structure import (
    MAX_EXTENDS,
    Leaf,
    Many,
    Obj,
    Seq,
    _filtered,
    build,
    merge,
)


def read(root: Path, files: dict[str, str]) -> dict[str, Any]:
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return scan_looker(root, root)


def views(scan: dict[str, Any], name: str) -> list[dict[str, Any]]:
    return [v for v in scan["views"] if v["name"] == name]


def view(scan: dict[str, Any], name: str) -> dict[str, Any]:
    [found] = views(scan, name)
    return found


def table(found: dict[str, Any]) -> str | None:
    return found.get("sql_table_name", {}).get("text")


def fields(found: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {f["name"]: f for f in found["fields"]}


def unknowns(scan: dict[str, Any], category: str | None = None) -> list[dict[str, Any]]:
    return [u for u in scan["unknowns"] if category is None or u["category"] == category]


def block(text: str) -> Obj:
    [item] = lookml.parse(text)
    assert isinstance(item, lookml.Block)
    return build(item, "f.lkml")


class TestMerging:
    """The rules of Looker's "Reusing code with extends", on merged LookML."""

    def test_a_named_block_merges_parameter_by_parameter(self):
        base = block("view: a { dimension: x { type: number sql: ${TABLE}.x ;; } }")
        over = block('view: a { dimension: x { type: string label: "X" } }')
        x = merge(base, over).get("dimension", "x")
        assert isinstance(x, Obj)
        assert {k: e.value.text for (k, _), e in x.slots.items() if isinstance(e, Leaf)} == {
            "type": "string",
            "sql": "${TABLE}.x",
            "label": '"X"' if False else "X",
        }

    def test_additive_parameters_keep_both(self):
        base = block('view: a { dimension: x { link: { url: "a" } } }')
        over = block('view: a { dimension: x { link: { url: "b" } } }')
        x = merge(base, over).get("dimension", "x")
        assert isinstance(x, Obj)
        links = x.get("link")
        assert isinstance(links, Many) and len(links.entries) == 2

    def test_an_additive_list_is_appended(self):
        base = block('view: a { measure: m { filters: [s: "x"] } }')
        over = block('view: a { measure: m { filters: [t: "y"] } }')
        m = merge(base, over).get("measure", "m")
        assert isinstance(m, Obj)
        filters = m.get("filters")
        assert isinstance(filters, Seq) and [p.key for p, _ in filters.items] == ["s", "t"]

    def test_a_block_of_filters_is_kept_with_the_list(self):
        """The older form, filters: { field: … value: … }, is additive too (LP-ngp)."""
        base = block('view: a { measure: m { filters: [s: "x"] } }')
        over = block('view: a { measure: m { filters: { field: t value: "y" } } }')
        m = merge(base, over).get("measure", "m")
        assert isinstance(m, Obj)
        assert _filtered(m.get("filters")) == ["s", "t"]

    def test_extended_star_puts_the_earlier_list_in_its_place(self):
        base = block("view: a { set: s { fields: [x, y] } }")
        over = block("view: a { set: s { fields: [z, EXTENDED*] } }")
        s = merge(base, over).get("set", "s")
        assert isinstance(s, Obj)
        found = s.get("fields")
        assert isinstance(found, Seq) and [v.text for v, _ in found.items] == ["z", "x", "y"]

    def test_a_list_otherwise_replaces(self):
        base = block("view: a { dimension_group: g { timeframes: [date, week] } }")
        over = block("view: a { dimension_group: g { timeframes: [month] } }")
        g = merge(base, over).get("dimension_group", "g")
        assert isinstance(g, Obj)
        found = g.get("timeframes")
        assert isinstance(found, Seq) and [v.text for v, _ in found.items] == ["month"]

    def test_extended_sql_puts_the_earlier_sql_in_its_place(self):
        base = block("view: a { dimension: d { sql: ${TABLE}.full ;; } }")
        over = block("view: a { dimension: d { sql: LEFT(${EXTENDED}, 50) ;; } }")
        d = merge(base, over).get("dimension", "d")
        assert isinstance(d, Obj)
        sql = d.get("sql")
        assert isinstance(sql, Leaf) and sql.value.text == "LEFT(${TABLE}.full, 50)"

    def test_a_parameter_written_twice_in_one_block_merges_too(self):
        found = block("view: a { sql_table_name: x ;; sql_table_name: y ;; }")
        value = found.get("sql_table_name")
        assert isinstance(value, Leaf) and value.value.text == "y"

    def test_merging_changes_neither_side(self):
        base = block("view: a { dimension: x { sql: a ;; } }")
        over = block("view: a { dimension: x { sql: b ;; } }")
        merge(base, over)
        x = base.get("dimension", "x")
        assert isinstance(x, Obj)
        sql = x.get("sql")
        assert isinstance(sql, Leaf) and sql.value.text == "a"


class TestExtends:
    def test_fields_are_merged_by_name_and_the_extending_view_wins(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "base.view.lkml": "view: base {\n  sql_table_name: s.base ;;\n"
                "  dimension: id { sql: ${TABLE}.id ;; }\n"
                "  dimension: status { type: number sql: ${TABLE}.status ;; }\n}\n",
                "user.view.lkml": 'include: "base.view"\nview: user {\n  extends: [base]\n'
                "  dimension: status { type: string }\n"
                "  dimension: age { sql: ${TABLE}.age ;; }\n}\n",
            },
        )
        user = view(scan, "user")
        assert table(user) == "s.base" and user["extends"] == ["base"]
        found = fields(user)
        assert list(found) == ["id", "status", "age"]
        assert found["status"]["type"] == "string"
        assert found["status"]["sql"]["text"] == "${TABLE}.status"
        assert found["status"]["file"] == "base.view.lkml"  # where it is first written
        # The view it extends is still there, as it was
        assert fields(view(scan, "base"))["status"]["type"] == "number"

    def test_with_several_the_last_listed_wins(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "a.view.lkml": "view: a { sql_table_name: a ;; }\n"
                "view: b { sql_table_name: b ;; }\n"
                "view: c { extends: [a, b] }\n"
                "view: d { extends: [b, a] }\n",
            },
        )
        assert table(view(scan, "c")) == "b" and table(view(scan, "d")) == "a"

    def test_a_chain_is_followed(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "a.view.lkml": "view: a { sql_table_name: a ;; dimension: x {} }\n"
                "view: b { extends: [a] dimension: y {} }\n"
                "view: c { extends: [b] dimension: z {} }\n",
            },
        )
        assert table(view(scan, "c")) == "a" and list(fields(view(scan, "c"))) == ["x", "y", "z"]

    def test_extension_required_is_not_inherited(self, tmp_path):
        scan = read(
            tmp_path,
            {"a.view.lkml": "view: a { extension: required }\nview: b { extends: [a] }\n"},
        )
        assert view(scan, "a")["extension_required"]
        assert not view(scan, "b")["extension_required"]

    def test_an_object_extended_but_not_defined_is_not_literal(self, tmp_path):
        scan = read(tmp_path, {"b.view.lkml": "view: b {\n  extends: [nowhere]\n}\n"})
        [found] = unknowns(scan, "not_literal")
        assert found["subject"] == "looker:view.b" and found["line"] == 2
        assert "extends the view 'nowhere', which no file read with it defines" in found["reason"]

    @pytest.mark.parametrize(
        "text",
        [
            "view: a { extends: [b] }\nview: b { extends: [a] }\n",
            "view: a { extends: [a] }\n",
        ],
        ids=["a-cycle", "itself"],
    )
    def test_extends_that_come_back_to_themselves(self, tmp_path, text):
        scan = read(tmp_path, {"a.view.lkml": text})
        assert any("in turn" in u["reason"] for u in unknowns(scan, "not_literal"))
        assert view(scan, "a")

    def test_a_chain_too_long_is_a_limit(self, tmp_path):
        text = "view: v0 { sql_table_name: t ;; }\n" + "".join(
            f"view: v{i} {{ extends: [v{i - 1}] }}\n" for i in range(1, MAX_EXTENDS + 3)
        )
        scan = read(tmp_path, {"a.view.lkml": text})
        assert unknowns(scan, "limit")
        assert table(view(scan, f"v{MAX_EXTENDS}")) == "t"

    def test_the_base_must_be_included(self, tmp_path):
        """The extending file does not include the base, and nothing includes both."""
        scan = read(
            tmp_path,
            {
                "base.view.lkml": "view: base { sql_table_name: b ;; }\n",
                "user.view.lkml": "view: user { extends: [base] }\n",
            },
        )
        assert unknowns(scan, "not_literal")
        assert table(view(scan, "user")) is None


class TestRefinements:
    MODEL = (
        'include: "/views/flights.view"\n'
        'include: "/refinements/first.lkml"\n'
        'include: "/refinements/second.lkml"\n'
    )

    def files(self, model_tail: str = "") -> dict[str, str]:
        return {
            "faa.model.lkml": self.MODEL + model_tail,
            "views/flights.view.lkml": "view: flights {\n  sql_table_name: raw.flights ;;\n"
            "  dimension: carrier { sql: ${TABLE}.carrier ;; }\n}\n",
            "refinements/first.lkml": 'include: "/views/flights.view"\n'
            "view: +flights { sql_table_name: first.flights ;; dimension: a {} }\n"
            "view: +flights { sql_table_name: first_again.flights ;; }\n",
            "refinements/second.lkml": "view: +flights {\n  sql_table_name: second.flights ;;\n"
            "  dimension: carrier { sql: ${TABLE}.carrier_code ;; }\n}\n",
        }

    def test_in_the_order_the_model_includes_them_and_line_by_line(self, tmp_path):
        scan = read(tmp_path, self.files())
        [in_model] = [v for v in views(scan, "flights") if v["models"] == ["faa"]]
        assert table(in_model) == "second.flights"
        assert [r["file"] for r in in_model["refinements"]] == [
            "refinements/first.lkml",
            "refinements/first.lkml",
            "refinements/second.lkml",
        ]
        found = fields(in_model)
        assert found["carrier"]["sql"]["text"] == "${TABLE}.carrier_code"
        assert "a" in found

    def test_the_model_s_own_refinements_come_last(self, tmp_path):
        scan = read(tmp_path, self.files("view: +flights { sql_table_name: model.flights ;; }\n"))
        [in_model] = [v for v in views(scan, "flights") if v["models"] == ["faa"]]
        assert table(in_model) == "model.flights"

    def test_a_refinement_file_included_by_no_model_is_read_on_its_own(self, tmp_path):
        files = self.files()
        files["faa.model.lkml"] = 'include: "/views/flights.view"\n'
        scan = read(tmp_path, files)
        by_models = {tuple(v["models"]): v for v in views(scan, "flights")}
        assert table(by_models[("faa",)]) == "raw.flights"
        # first.lkml includes the view, so it is read with its refinements, in no model
        assert table(by_models[()]) == "first_again.flights"
        # second.lkml includes nothing: it refines a view no file read with it defines
        [found] = unknowns(scan, "not_literal")
        assert found["file"] == "refinements/second.lkml" and found["line"] == 1
        assert "a refinement of the view 'flights'" in found["reason"]

    def test_one_view_two_models_two_variants(self, tmp_path):
        files = self.files()
        files["plain.model.lkml"] = 'include: "/views/flights.view"\n'
        scan = read(tmp_path, files)
        assert sorted((v["models"], table(v)) for v in views(scan, "flights")) == [
            (["faa"], "second.flights"),
            (["plain"], "raw.flights"),
        ]

    def test_the_same_variant_in_two_models_is_read_once(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "a.model.lkml": 'include: "/views/*.view"\n',
                "b.model.lkml": 'include: "/views/*.view"\n',
                "views/x.view.lkml": "view: x { sql_table_name: t ;; }\n",
            },
        )
        assert view(scan, "x")["models"] == ["a", "b"]

    def test_extends_in_a_refinement_are_appended(self, tmp_path):
        """Looker's own example: the object's extends, its refinements' extends, the object, then
        its refinements, each winning over the ones before."""
        base = (
            "view: orders_base { sql_table_name: orders_base ;; extension: required }\n"
            "view: users_base { sql_table_name: users_base ;; extension: required }\n"
        )

        def orders(own: str, refined: str) -> str:
            return (
                f"view: orders {{ extends: [orders_base] {own} }}\n"
                f"view: +orders {{ extends: [users_base] {refined} }}\n"
            )

        cases = [
            (orders("sql_table_name: own ;;", "sql_table_name: refined ;;"), "refined"),
            (orders("sql_table_name: own ;;", ""), "own"),
            (orders("", ""), "users_base"),
        ]
        for i, (text, wanted) in enumerate(cases):
            scan = read(tmp_path / str(i), {"a.view.lkml": base + text})
            found = view(scan, "orders")
            assert table(found) == wanted
            assert found["extends"] == ["orders_base", "users_base"]

    def test_explores_are_refined_and_extended_too(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "shop.model.lkml": "explore: base { extension: required join: users {} }\n"
                "explore: orders { extends: [base] }\n"
                "explore: +orders { from: orders_v2 join: items {} }\n",
            },
        )
        [found] = [e for e in scan["explores"] if e["name"] == "orders"]
        assert found["model"] == "shop" and found["from"]["text"] == "orders_v2"
        assert [j["name"] for j in found["joins"]] == ["users", "items"]


class TestScopes:
    def test_views_in_no_model_are_read(self, tmp_path):
        scan = read(tmp_path, {"views/x.view.lkml": "view: x { sql_table_name: t ;; }\n"})
        assert view(scan, "x")["models"] == [] and scan["models"] == []

    def test_an_explore_file_in_two_models_is_an_explore_in_each(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "a.model.lkml": 'include: "orders.explore"\n',
                "b.model.lkml": 'include: "orders.explore"\n',
                "orders.explore.lkml": "explore: orders {}\n",
            },
        )
        assert sorted(e["model"] for e in scan["explores"]) == ["a", "b"]

    def test_an_explore_in_no_model(self, tmp_path):
        scan = read(
            tmp_path,
            {"orders.explore.lkml": "explore: orders {\n  extends: [nowhere]\n}\n"},
        )
        [found] = scan["explores"]
        assert found["model"] is None
        [unknown] = unknowns(scan)
        assert unknown["subject"] is None and unknown["file"] == "orders.explore.lkml"

    def test_an_object_defined_twice_in_a_scope(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "m.model.lkml": 'include: "/views/*.view"\n',
                "views/a.view.lkml": "view: x { sql_table_name: a ;; }\n",
                "views/b.view.lkml": "view: x { sql_table_name: b ;; }\n",
            },
        )
        [found] = unknowns(scan, "not_literal")
        assert found["file"] == "views/b.view.lkml" and "defined again" in found["reason"]
        assert table(view(scan, "x")) == "a"

    @pytest.mark.parametrize(
        "files",
        [
            {"a.lkml": 'include: "b.lkml"\nview: a {}\n', "b.lkml": 'include: "a.lkml"\n'},
            {"a.lkml": 'include: "a.lkml"\nview: a {}\n'},
        ],
        ids=["a-cycle", "itself"],
    )
    def test_includes_that_come_back(self, tmp_path, files):
        scan = read(tmp_path, files)
        assert view(scan, "a") and not unknowns(scan)

    def test_scopes_are_bounded(self, tmp_path, monkeypatch):
        monkeypatch.setattr(structure, "MAX_SCOPE_WORK", 50)
        files = {f"m{i}.model.lkml": 'include: "/v*.lkml"\n' for i in range(20)}
        files |= {f"v{i}.lkml": f"view: v{i} {{}}\n" for i in range(20)}
        scan = read(tmp_path, files)
        assert any("limit of work" in p for p in scan["problems"])


class TestValues:
    def test_constants_are_filled_in(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "manifest.lkml": 'constant: schema { value: "analytics" }\n',
                "a.view.lkml": "view: a { sql_table_name: @{schema}.a ;; }\n",
            },
        )
        assert table(view(scan, "a")) == "analytics.a"

    def test_liquid_is_an_unknown_at_the_line_of_its_tag(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "a.view.lkml": "view: a {\n  derived_table: {\n    sql:\n      SELECT id\n"
                "      FROM t\n      WHERE {% if x %} 1 {% endif %} ;;\n  }\n"
                "  dimension: d {\n    sql: {{ x }} ;;\n  }\n}\n",
            },
        )
        found = {(u["subject"], u["line"]) for u in unknowns(scan, "liquid")}
        assert found == {("looker:view.a", 6), ("looker:view.a#d", 9)}
        assert view(scan, "a")["derived_table"]["sql"]["liquid"]

    def test_liquid_from_a_constant_is_at_the_line_that_uses_it(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "manifest.lkml": "constant: s { value: \"{{ _user_attributes['s'] }}\" }\n",
                "a.view.lkml": "view: a {\n  derived_table: {\n    sql: SELECT 1\n"
                "    FROM @{s}.t ;;\n  }\n}\n",
            },
        )
        [found] = unknowns(scan, "liquid")
        assert found["line"] == 4 and "_user_attributes" in found["reason"]

    def test_a_view_that_must_be_extended_has_no_unknowns_of_its_own(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "a.view.lkml": "view: base {\n  extension: required\n"
                "  sql_table_name: {{ x }} ;;\n}\n"
                "view: a { extends: [base] }\n",
            },
        )
        [found] = unknowns(scan, "liquid")
        assert found["subject"] == "looker:view.a" and found["line"] == 3

    def test_a_templated_filter_is_set_aside(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "a.view.lkml": "view: a { derived_table: { sql: SELECT 1 FROM t WHERE "
                "{% condition f %} t.x {% endcondition %} ;; } filter: f {} }\n",
            },
        )
        assert not unknowns(scan)
        sql = view(scan, "a")["derived_table"]["sql"]
        assert sql["text"] == "SELECT 1 FROM t WHERE 1=1" and "liquid" not in sql

    def test_what_later_tasks_read(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "a.view.lkml": "view: a {\n"
                "  derived_table: {\n    explore_source: orders {\n"
                "      column: id { field: orders.id }\n"
                "      derived_column: n { sql: id + 1 ;; }\n    }\n  }\n"
                "  dimension_group: created {\n    type: duration\n    intervals: [day, week]\n"
                "    sql_start: ${TABLE}.a ;;\n    sql_end: ${TABLE}.b ;;\n  }\n}\n",
            },
        )
        found = view(scan, "a")
        source = found["derived_table"]["explore_source"]
        assert source["explore"] == "orders"
        assert source["columns"][0]["field"]["text"] == "orders.id"
        assert source["derived_columns"][0]["sql"]["text"] == "id + 1"
        group = fields(found)["created"]
        assert group["kind"] == "dimension_group" and group["intervals"] == ["day", "week"]
        assert group["sql_start"]["text"] == "${TABLE}.a" and group["sql_end"]["line"] == 12


NAMES = st.sampled_from(["a", "b", "c"])
FILES = st.sampled_from(["m.model.lkml", "x.view.lkml", "y.lkml", "sub/z.view.lkml"])
INCLUDES = st.sampled_from(
    ["/*.view", "/**/*", "x.view", "../y.lkml", "/sub/z.view", "/nowhere.view", "//p/x", "*"]
)
OBJECT = st.builds(
    lambda kind, plus, name, extends, table: (
        f"{kind}: {'+' if plus else ''}{name} {{ "
        + (f"extends: [{', '.join(extends)}] " if extends else "")
        + (f"sql_table_name: {table} ;; " if table else "")
        + "}\n"
    ),
    st.sampled_from(["view", "explore"]),
    st.booleans(),
    NAMES,
    st.lists(NAMES, max_size=3),
    st.sampled_from(["", "t", "@{c}", "{{ x }}"]),
)
FILE = st.builds(
    lambda includes, objects: "".join(f'include: "{i}"\n' for i in includes) + "".join(objects),
    st.lists(INCLUDES, max_size=3),
    st.lists(OBJECT, max_size=4),
)


@settings(
    max_examples=150, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
@given(st.dictionaries(FILES, FILE, min_size=1))
def test_any_project_of_includes_extends_and_refinements_is_read(tmp_path_factory, files):
    """Whatever the includes, extends and refinements, a read ends, and every unknown is at a line
    of a file it read."""
    root = tmp_path_factory.mktemp("project")
    files["manifest.lkml"] = 'constant: c { value: "@{c}" }\n'
    found = read(root, files)
    for unknown in found["unknowns"]:
        assert unknown["file"] in files
        assert 1 <= unknown["line"] <= files[unknown["file"]].count("\n") + 1
    names = {v["name"] for v in found["views"]}
    assert names <= {"a", "b", "c"}
