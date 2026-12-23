"""LookML dashboards (task 9.4): the fields each reads, in the reader's child process."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from lineagepilot_core.readers.looker import dashboards
from lineagepilot_core.readers.looker.scan import scan_looker

MODEL = (
    'include: "*.view"\n'
    "explore: orders {\n  join: buyer { from: customers }\n  join: items {}\n}\n"
    "explore: people {\n  from: customers\n}\n"
)
VIEWS = "view: orders {}\nview: customers {}\nview: items {}\n"


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def read(root: Path, board: str, **extra: str) -> dict[str, Any]:
    files = {"shop.model.lkml": MODEL, "views.view.lkml": VIEWS, "shop.dashboard.lookml": board}
    for relative, text in {**files, **extra}.items():
        write(root, relative, text)
    return scan_looker(root, root, ["."])


def reads(found: dict[str, Any], name: str = "shop") -> list[tuple[str, str, int]]:
    [board] = [d for d in found["dashboards"] if d["name"] == name]
    return sorted((r["view"], r["field"], r["line"]) for r in board["reads"])


def unknowns(found: dict[str, Any]) -> list[tuple[str, str, int, str | None, str]]:
    return [
        (u["category"], u["file"], u["line"], u["subject"], u["reason"]) for u in found["unknowns"]
    ]


class TestElements:
    def test_every_field_an_element_names(self, tmp_path):
        board = """\
- dashboard: shop
  title: Shop
  elements:
  - name: sales
    type: looker_column
    model: shop
    explore: orders
    fields: [orders.created_month, buyer.name, orders.total]
    pivots: [items.category]
    sorts: [orders.created_month desc 0]
    filters:
      orders.status: complete
    listen:
      Region: buyer.region
  - name: count
    type: single_value
    model: shop
    explore: people
    measures: [people.count]
    dimensions: people.city
  - name: note
    type: text
    title_text: Hello
"""
        found = read(tmp_path, board)
        assert reads(found) == [
            ("customers", "city", 20),
            ("customers", "count", 19),
            ("customers", "name", 8),
            ("customers", "region", 14),
            ("items", "category", 9),
            ("orders", "created_month", 8),
            ("orders", "status", 12),
            ("orders", "total", 8),
        ]
        [board_json] = found["dashboards"]
        assert board_json | {"reads": None} == {
            "name": "shop",
            "file": "shop.dashboard.lookml",
            "line": 1,
            "extension_required": False,
            "extends": [],
            "reads": None,
            "unknown": False,
        }
        assert found["unknowns"] == []

    def test_merged_queries_and_dashboard_filters(self, tmp_path):
        board = """\
- dashboard: shop
  filters:
  - name: Region
    type: field_filter
    model: shop
    explore: people
    field: people.region
  - name: Date
    type: date_filter
  elements:
  - name: merged
    merged_queries:
    - model: shop
      explore: orders
      fields: [orders.id, orders.total]
    - model: shop
      explore: people
      fields: [people.id]
"""
        assert reads(read(tmp_path, board)) == [
            ("customers", "id", 18),
            ("customers", "region", 7),
            ("orders", "id", 15),
            ("orders", "total", 15),
        ]

    def test_table_calculations_and_custom_fields_are_their_own(self, tmp_path):
        board = """\
- dashboard: shop
  elements:
  - name: e
    model: shop
    explore: orders
    fields: [orders.total, share_of_total]
    sorts: [share_of_total desc]
"""
        assert reads(read(tmp_path, board)) == [("orders", "total", 6)]

    def test_an_explore_in_any_model_when_the_element_names_none(self, tmp_path):
        board = (
            "- dashboard: shop\n  elements:\n  - name: e\n    explore: orders\n"
            "    fields: [orders.id]\n"
        )
        assert reads(read(tmp_path, board)) == [("orders", "id", 5)]


class TestUnknowns:
    @pytest.mark.parametrize(
        ("element", "line", "reason"),
        [
            (
                "    model: shop\n    explore: nope\n",
                5,
                "the explore 'nope' is not in the model 'shop'",
            ),
            (
                "    model: other\n    explore: orders\n",
                5,
                "the explore 'orders' is not in the model 'other'",
            ),
            ("    explore: nope\n", 4, "the explore 'nope' is not in any model"),
            ("    model: shop\n", 5, "it names fields but no explore"),
        ],
    )
    def test_an_explore_the_reader_cannot_find(self, tmp_path, element, line, reason):
        board = f"- dashboard: shop\n  elements:\n  - name: e\n{element}    fields: [orders.id]\n"
        found = read(tmp_path, board)
        [one] = found["dashboards"]
        assert one["unknown"] is True and one["reads"] == []
        assert unknowns(found) == [
            ("not_literal", "shop.dashboard.lookml", line, "looker:dashboard.shop", reason)
        ]

    def test_a_view_the_explore_does_not_have(self, tmp_path):
        board = (
            "- dashboard: shop\n  elements:\n  - name: e\n    model: shop\n    explore: orders\n"
            "    fields: [orders.id, nope.x]\n"
        )
        found = read(tmp_path, board)
        assert reads(found) == [("orders", "id", 6)]
        assert unknowns(found) == [
            (
                "not_literal",
                "shop.dashboard.lookml",
                6,
                "looker:dashboard.shop",
                "'nope.x': the explore 'orders' has no view 'nope'",
            )
        ]

    def test_a_base_view_named_by_its_view_name(self, tmp_path):
        """explore: headcount { view_name: orders } names its base view's fields orders.x, and the
        explore's own name is taken too (LP-v8n); with from:, view_name: is the alias."""
        hr = (
            'include: "*.view"\n'
            "explore: headcount {\n  view_name: orders\n}\n"
            "explore: buyers {\n  from: customers\n  view_name: buyer\n}\n"
        )
        board = (
            "- dashboard: shop\n  elements:\n  - name: e\n    model: hr\n    explore: headcount\n"
            "    fields: [orders.id, headcount.total]\n"
            "  - name: f\n    model: hr\n    explore: buyers\n    fields: [buyer.name]\n"
        )
        found = read(tmp_path, board, **{"hr.model.lkml": hr})
        assert reads(found) == [
            ("customers", "name", 10),
            ("orders", "id", 6),
            ("orders", "total", 6),
        ]
        assert unknowns(found) == []

    @pytest.mark.parametrize(
        ("text", "line", "reason"),
        [
            ("- dashboard: shop\n  elements: [\n", 3, "the YAML cannot be parsed: "),
            ("dashboard: shop\n", 1, "the file is not a list of dashboards"),
            ("- title: no name\n- dashboard: shop\n", 1, "an entry here is not a dashboard"),
        ],
    )
    def test_a_file_that_is_not_dashboards(self, tmp_path, text, line, reason):
        found = read(tmp_path, text)
        [(category, file, at, subject, said)] = unknowns(found)
        assert (category, file, at, subject) == (
            "syntax_error",
            "shop.dashboard.lookml",
            line,
            None,
        )
        assert said.startswith(reason)

    def test_an_empty_file_has_no_dashboards(self, tmp_path):
        found = read(tmp_path, "")
        assert found["dashboards"] == [] and found["unknowns"] == []

    def test_a_name_used_twice_is_read_once(self, tmp_path):
        board = (
            "- dashboard: shop\n  elements:\n"
            "  - {name: a, model: shop, explore: orders, fields: [orders.id]}\n"
            "- dashboard: shop\n  elements:\n"
            "  - {name: b, model: shop, explore: orders, fields: [orders.total]}\n"
        )
        assert reads(read(tmp_path, board)) == [("orders", "id", 3)]

    def test_aliases_that_would_expand_too_far(self, tmp_path):
        """A "billion laughs": the bounded YAML reader refuses it."""
        lines = ["- dashboard: shop", "  a0: &a0 [x, x, x, x, x, x, x, x, x, x]"]
        for i in range(1, 9):
            lines.append(f"  a{i}: &a{i} [{', '.join([f'*a{i - 1}'] * 10)}]")
        found = read(tmp_path, "\n".join(lines) + "\n")
        assert [u[0] for u in unknowns(found)] == ["syntax_error"]


class TestExtends:
    BASE = (
        "- dashboard: base\n  extension: required\n  elements:\n"
        "  - {name: a, model: shop, explore: orders, fields: [orders.id]}\n"
    )

    def test_it_reads_what_it_extends(self, tmp_path):
        board = self.BASE + (
            "- dashboard: shop\n  extends: base\n  elements:\n"
            "  - {name: b, model: shop, explore: orders, fields: [orders.total]}\n"
        )
        found = read(tmp_path, board)
        assert [d["name"] for d in found["dashboards"]] == ["shop"]
        assert reads(found) == [("orders", "id", 4), ("orders", "total", 8)]
        assert found["dashboards"][0]["extends"] == ["base"]

    def test_across_files_and_through_a_chain(self, tmp_path):
        board = "- dashboard: shop\n  extends: [middle]\n"
        middle = "- dashboard: middle\n  extends: base\n"
        found = read(
            tmp_path,
            board,
            **{"middle.dashboard.lookml": middle, "base.dashboard.lookml": self.BASE},
        )
        assert reads(found) == [("orders", "id", 4)]
        assert reads(found, "middle") == [("orders", "id", 4)]

    @pytest.mark.parametrize(
        ("board", "reason"),
        [
            (
                "- dashboard: shop\n  extends: gone\n",
                "extends 'gone', which the reader did not find",
            ),
            ("- dashboard: shop\n  extends: shop\n", "extends 'shop', which comes back to 'shop'"),
            (
                "- dashboard: shop\n  extends: other\n- dashboard: other\n  extends: shop\n",
                "extends 'shop', which comes back to 'other'",
            ),
        ],
    )
    def test_one_that_cannot_be_followed(self, tmp_path, board, reason):
        found = read(tmp_path, board)
        assert reason in [u[4] for u in unknowns(found)]
        assert all(d["unknown"] for d in found["dashboards"])

    def test_a_chain_too_deep(self, tmp_path, monkeypatch):
        monkeypatch.setattr(dashboards, "MAX_EXTENDS", 2)
        board = "".join(f"- dashboard: d{i}\n  extends: d{i + 1}\n" for i in range(4))
        board += "- dashboard: d4\n"
        found = read(tmp_path, board)
        assert any("over 2 deep" in u[4] for u in unknowns(found))


class TestLimits:
    def test_over_the_cap_is_not_read(self, tmp_path, monkeypatch):
        monkeypatch.setattr(dashboards, "MAX_TOTAL", 10)
        board = "- dashboard: shop\n  elements: []\n"
        found = read(tmp_path, board, **{"z.dashboard.lookml": board.replace("shop", "z")})
        assert [d["name"] for d in found["dashboards"]] == ["shop"]
        [(category, file, line, subject, reason)] = unknowns(found)
        assert (category, file, subject) == ("limit", "z.dashboard.lookml", None)
        assert "over 0 MB of LookML dashboards" in reason

    def test_a_file_that_cannot_be_read(self, tmp_path, monkeypatch):
        monkeypatch.setattr(dashboards, "read_capped", lambda *args: None)
        found = read(tmp_path, "- dashboard: shop\n")
        assert found["dashboards"] == []
        assert "shop.dashboard.lookml could not be read" in found["problems"]

    def test_a_hash_for_each_file(self, tmp_path):
        found = read(tmp_path, "- dashboard: shop\n")
        assert len(found["hashes"]["shop.dashboard.lookml"]) == 64
