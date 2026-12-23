"""What each view's table is, as names (task 9.3): in the reader's child process, before linking."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from lineagepilot_core.readers.looker import tables
from lineagepilot_core.readers.looker.scan import scan_looker


def write(root: Path, relative: str, text: str) -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def read(root: Path, files: dict[str, str], **options: Any) -> dict[str, Any]:
    for relative, text in files.items():
        write(root, relative, text)
    return scan_looker(root, root, ["."], **options)


def table_of(scan: dict[str, Any], name: str) -> dict[str, Any]:
    [view] = [v for v in scan["views"] if v["name"] == name]
    return view["table"]


def names(table: dict[str, Any]) -> list[list[str | None]]:
    return [r["parts"] for r in table["reads"]]


def unknowns(scan: dict[str, Any]) -> list[tuple[str, int, str]]:
    return [(u["category"], u["line"], u["reason"]) for u in scan["unknowns"]]


def manifest(root: Path, adapter: str, sort: bool = False) -> Path:
    data = {"metadata": {"dbt_schema_version": "v12", "adapter_type": adapter}, "nodes": {}}
    path = root / "target" / "manifest.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, sort_keys=sort), encoding="utf-8")
    return path


class TestSqlTableName:
    @pytest.mark.parametrize(
        ("written", "parts"),
        [
            ("orders", [None, None, "orders"]),
            ("analytics.orders", [None, "analytics", "orders"]),
            ("db.analytics.orders", ["db", "analytics", "orders"]),
            ('"DB"."ANALYTICS"."ORDERS"', ["DB", "ANALYTICS", "ORDERS"]),
            ("server.db.analytics.orders", ["db", "analytics", "orders"]),
            ("analytics.orders AS o", [None, "analytics", "orders"]),
            ("analytics.orders -- the mart\n", [None, "analytics", "orders"]),
        ],
    )
    def test_a_table_name(self, tmp_path, written, parts):
        scan = read(tmp_path, {"v.view.lkml": f"view: v {{\n  sql_table_name: {written} ;;\n}}\n"})
        found = table_of(scan, "v")
        assert names(found) == [parts] and not found["unknown"] and found["views"] == []
        assert found["reads"][0] | {"parts": None} == {
            "parts": None,
            "file": "v.view.lkml",
            "line": 2,
            "how": "sql_table_name",
        }

    def test_bigquery_quotes_the_whole_name_at_once(self, tmp_path):
        scan = read(
            tmp_path,
            {"v.view.lkml": "view: v {\n  sql_table_name: `proj.analytics.orders` ;;\n}\n"},
            sql_dialect="bigquery",
        )
        assert names(table_of(scan, "v")) == [["proj", "analytics", "orders"]]

    def test_a_subquery_reads_its_tables(self, tmp_path):
        text = "view: v {\n  sql_table_name: (SELECT * FROM a.b JOIN c.d USING (id)) ;;\n}\n"
        scan = read(tmp_path, {"v.view.lkml": text})
        assert names(table_of(scan, "v")) == [[None, "a", "b"], [None, "c", "d"]]

    def test_with_a_constant(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "manifest.lkml": 'constant: schema { value: "analytics" }\n',
                "v.view.lkml": "view: v {\n  sql_table_name: @{schema}.orders ;;\n}\n",
            },
        )
        assert names(table_of(scan, "v")) == [[None, "analytics", "orders"]]

    def test_a_constant_that_is_not_literal_is_not_known(self, tmp_path):
        scan = read(tmp_path, {"v.view.lkml": "view: v {\n  sql_table_name: @{nope}.t ;;\n}\n"})
        found = table_of(scan, "v")
        assert found["unknown"] and found["reads"] == []
        assert [u[0] for u in unknowns(scan)] == ["not_literal"]

    def test_a_derived_table_s_constant_that_is_not_literal(self, tmp_path):
        text = "view: v {\n  derived_table: { sql: SELECT a FROM @{nope}.t ;; }\n}\n"
        scan = read(tmp_path, {"v.view.lkml": text})
        assert table_of(scan, "v") == {"reads": [], "views": [], "unknown": True}
        assert [u[0] for u in unknowns(scan)] == ["not_literal"]

    def test_an_empty_name_is_not_known(self, tmp_path):
        scan = read(tmp_path, {"v.view.lkml": "view: v {\n  sql_table_name:  ;;\n}\n"})
        assert table_of(scan, "v")["unknown"]
        assert unknowns(scan) == [("not_literal", 2, "sql_table_name is empty")]

    def test_a_name_that_cannot_be_parsed(self, tmp_path):
        scan = read(tmp_path, {"v.view.lkml": "view: v {\n  sql_table_name: a..b) ;;\n}\n"})
        [(category, line, reason)] = unknowns(scan)
        assert category == "sql" and line == 2
        assert reason.startswith("sql_table_name: the SQL cannot be parsed: ")
        assert table_of(scan, "v") == {"reads": [], "views": [], "unknown": True}

    def test_more_than_a_table_name(self, tmp_path):
        text = "view: v {\n  sql_table_name: a.b; DROP TABLE c.d ;;\n}\n"
        scan = read(tmp_path, {"v.view.lkml": text})
        assert table_of(scan, "v") == {"reads": [], "views": [], "unknown": True}
        assert unknowns(scan) == [("sql", 2, "sql_table_name: it is not one table's name")]

    def test_both_it_and_a_derived_table(self, tmp_path):
        text = (
            "view: v {\n  sql_table_name: a.b ;;\n"
            "  derived_table: { sql: SELECT 1 FROM c.d ;; }\n}\n"
        )
        scan = read(tmp_path, {"v.view.lkml": text})
        assert table_of(scan, "v") == {"reads": [], "views": [], "unknown": True}
        assert unknowns(scan) == [
            (
                "not_literal",
                2,
                "the view has both sql_table_name and derived_table, which Looker rejects",
            )
        ]


class TestTheDefault:
    def test_a_view_with_no_table_reads_its_own_name(self, tmp_path):
        """Looker's reference: such a view reads the table named like it (the owner's decision,
        28 November 2026)."""
        scan = read(tmp_path, {"v.view.lkml": "\nview: users {\n  dimension: id {}\n}\n"})
        assert table_of(scan, "users")["reads"] == [
            {"parts": [None, None, "users"], "file": "v.view.lkml", "line": 2, "how": "default"}
        ]

    def test_a_view_that_must_be_extended_reads_nothing_of_its_own(self, tmp_path):
        text = "view: base {\n  extension: required\n  sql_table_name: {{ x }} ;;\n}\n"
        scan = read(tmp_path, {"v.view.lkml": text})
        [view] = scan["views"]
        assert "table" not in view and scan["unknowns"] == []

    def test_one_that_extends_takes_its_table(self, tmp_path):
        text = (
            "view: base {\n  extension: required\n  sql_table_name: a.b ;;\n}\n"
            "view: child {\n  extends: [base]\n}\n"
        )
        scan = read(tmp_path, {"v.view.lkml": text})
        assert names(table_of(scan, "child")) == [[None, "a", "b"]]


class TestDerivedSql:
    def test_what_its_sql_reads_but_not_its_ctes(self, tmp_path):
        text = (
            "view: v {\n  derived_table: {\n    sql:\n"
            "      WITH recent AS (SELECT * FROM analytics.orders WHERE x > 1)\n"
            "      SELECT r.id, c.name FROM recent r\n"
            "      LEFT JOIN analytics.customers c ON c.id = r.customer_id\n"
            "      WHERE {% condition f %} c.name {% endcondition %} ;;\n"
            "  }\n}\n"
        )
        scan = read(tmp_path, {"v.view.lkml": text})
        found = table_of(scan, "v")
        assert sorted(names(found)) == [
            [None, "analytics", "customers"],
            [None, "analytics", "orders"],
        ]
        assert {r["how"] for r in found["reads"]} == {"derived_table"}
        assert {r["line"] for r in found["reads"]} == {4} and scan["unknowns"] == []

    def test_another_views_table(self, tmp_path):
        files = {
            "a.view.lkml": "view: a {\n  sql_table_name: x.y ;;\n}\n",
            "b.view.lkml": (
                "view: b {\n  derived_table: {\n"
                "    sql: SELECT * FROM ${a.SQL_TABLE_NAME} JOIN z.w USING (id) ;;\n  }\n}\n"
            ),
            "c.view.lkml": "view: c {\n  sql_table_name: ${b.SQL_TABLE_NAME} ;;\n}\n",
        }
        scan = read(tmp_path, files)
        b, c = table_of(scan, "b"), table_of(scan, "c")
        assert names(b) == [[None, "z", "w"]]
        assert b["views"] == [
            {"name": "a", "file": "b.view.lkml", "line": 3, "how": "derived_table"}
        ]
        assert c["reads"] == [] and [v["name"] for v in c["views"]] == ["b"]

    def test_a_view_the_reader_did_not_find(self, tmp_path):
        text = "view: b {\n  derived_table: { sql: SELECT * FROM ${gone.SQL_TABLE_NAME} ;; }\n}\n"
        scan = read(tmp_path, {"b.view.lkml": text})
        assert table_of(scan, "b")["unknown"]
        assert unknowns(scan) == [
            (
                "not_literal",
                2,
                "derived_table: ${gone.SQL_TABLE_NAME} names a view the reader did not find",
            )
        ]

    def test_a_table_named_by_another_reference(self, tmp_path):
        text = "view: b {\n  derived_table: { sql: SELECT * FROM s.${a.name} ;; }\n}\n"
        scan = read(tmp_path, {"b.view.lkml": text})
        assert table_of(scan, "b")["unknown"]
        assert unknowns(scan) == [
            ("not_literal", 2, "derived_table: a table is named by s.${a.name}")
        ]

    def test_a_table_that_is_a_reference_of_another_kind(self, tmp_path):
        text = "view: b {\n  derived_table: { sql: SELECT * FROM ${a.name} ;; }\n}\n"
        scan = read(tmp_path, {"b.view.lkml": text})
        assert unknowns(scan) == [
            ("not_literal", 2, "derived_table: a table is named by ${a.name}")
        ]

    def test_a_reference_elsewhere_does_not_matter(self, tmp_path):
        text = "view: b {\n  derived_table: { sql: SELECT ${a.name} AS n FROM s.t ;; }\n}\n"
        scan = read(tmp_path, {"b.view.lkml": text})
        assert names(table_of(scan, "b")) == [[None, "s", "t"]] and scan["unknowns"] == []

    def test_sql_that_cannot_be_parsed_is_an_unknown_at_its_line(self, tmp_path):
        text = "view: b {\n  derived_table: {\n    sql: SELECT 1\n      FROM (((( ;;\n  }\n}\n"
        scan = read(tmp_path, {"b.view.lkml": text})
        [(category, line, reason)] = unknowns(scan)
        assert category == "sql" and line == 4
        assert reason.startswith("derived_table: the SQL cannot be parsed: ParseError")
        assert table_of(scan, "b")["unknown"]

    def test_nesting_that_would_recurse_too_deep(self, tmp_path):
        sql = "SELECT " + "(" * 5000 + "1" + ")" * 5000
        text = f"view: b {{\n  derived_table: {{ sql: {sql} ;; }}\n}}\n"
        scan = read(tmp_path, {"b.view.lkml": text})
        [(category, line, reason)] = unknowns(scan)
        assert category == "sql" and "RecursionError" in reason

    def test_liquid_makes_it_unknown(self, tmp_path):
        text = (
            "view: b {\n  derived_table: {\n"
            "    sql: SELECT * FROM s.t WHERE x = {% parameter p %} ;;\n  }\n}\n"
        )
        scan = read(tmp_path, {"b.view.lkml": text})
        assert table_of(scan, "b") == {"reads": [], "views": [], "unknown": True}
        assert [u[0] for u in unknowns(scan)] == ["liquid"]

    def test_neither_sql_nor_explore_source(self, tmp_path):
        text = (
            "view: b {\n  derived_table: {\n    sql_create: CREATE TABLE x AS SELECT 1 ;;\n  }\n}\n"
        )
        scan = read(tmp_path, {"b.view.lkml": text})
        assert table_of(scan, "b")["unknown"]
        assert unknowns(scan) == [
            (
                "not_literal",
                2,
                "its derived_table has neither sql nor explore_source; sql_create and "
                "create_process are not read",
            )
        ]

    def test_several_statements(self, tmp_path):
        text = "view: b {\n  derived_table: { sql: SELECT 1 FROM a.b; SELECT 2 FROM c.d ;; }\n}\n"
        scan = read(tmp_path, {"b.view.lkml": text})
        assert names(table_of(scan, "b")) == [[None, "a", "b"], [None, "c", "d"]]

    def test_sql_that_is_not_a_query(self, tmp_path):
        text = "view: b {\n  derived_table: { sql: INSERT INTO a.b SELECT * FROM c.d ;; }\n}\n"
        scan = read(tmp_path, {"b.view.lkml": text})
        assert table_of(scan, "b") == {"reads": [], "views": [], "unknown": True}
        assert unknowns(scan) == [("sql", 2, "derived_table: the SQL is not a query")]

    def test_a_union_is_a_query(self, tmp_path):
        sql = "SELECT 1 FROM a.b UNION ALL SELECT 2 FROM c.d"
        text = f"view: b {{\n  derived_table: {{ sql: {sql} ;; }}\n}}\n"
        scan = read(tmp_path, {"b.view.lkml": text})
        assert sorted(names(table_of(scan, "b"))) == [[None, "a", "b"], [None, "c", "d"]]

    def test_empty_sql(self, tmp_path):
        scan = read(tmp_path, {"b.view.lkml": "view: b {\n  derived_table: { sql: ; ;; }\n}\n"})
        assert unknowns(scan) == [("sql", 2, "derived_table: the SQL is empty")]

    def test_over_the_cap_is_not_parsed(self, tmp_path, monkeypatch):
        monkeypatch.setattr(tables, "MAX_SQL_TOTAL", 25)
        files = {
            "a.view.lkml": "view: a {\n  derived_table: { sql: SELECT * FROM s.one ;; }\n}\n",
            "b.view.lkml": "view: b {\n  derived_table: { sql: SELECT * FROM s.two ;; }\n}\n",
        }
        scan = read(tmp_path, files)
        assert names(table_of(scan, "a")) == [[None, "s", "one"]]
        assert table_of(scan, "b")["unknown"]
        [(category, line, reason)] = unknowns(scan)
        assert category == "limit" and line == 2 and "over 0 MB of SQL" in reason


class TestLiquidBeforeTheName:
    """Liquid that stands for whole leading parts of a ``sql_table_name`` leaves the rest, read as
    a partial name (the owner's decision, 28 November 2026), and so does Liquid that is only some
    of a leading part (LP-idv). The Liquid is an unknown still."""

    @pytest.mark.parametrize(
        ("written", "parts"),
        [
            ("{{ _user_attributes['schema'] }}.orders", [None, None, "orders"]),
            ("{{ a }}.{{ b }}.orders", [None, None, "orders"]),
            ("{{ db }}.analytics.orders", [None, "analytics", "orders"]),
            ("{%- if x -%}{{ a }}{%- endif -%}.orders", [None, None, "orders"]),
            ("analytics_{{ x }}.orders", [None, None, "orders"]),
            (
                "{{ _user_attributes['dbt_database'] }}.{{ _user_attributes['dataset'] }}"
                '_ARTIFACTS."MODEL_DAGS_DIM"',
                [None, None, "MODEL_DAGS_DIM"],
            ),
            ("{{ db }}_raw.analytics.orders", [None, "analytics", "orders"]),
        ],
    )
    def test_the_rest_is_read(self, tmp_path, written, parts):
        scan = read(tmp_path, {"v.view.lkml": f"view: v {{\n  sql_table_name: {written} ;;\n}}\n"})
        found = table_of(scan, "v")
        assert names(found) == [parts] and found["reads"][0]["prefix"] is True
        assert not found["unknown"]
        assert [u[0] for u in unknowns(scan)] == ["liquid"]

    def test_inside_bigquerys_quotes(self, tmp_path):
        text = "view: v {\n  sql_table_name: `{{ _user_attributes['p'] }}.analytics.orders` ;;\n}\n"
        scan = read(tmp_path, {"v.view.lkml": text}, sql_dialect="bigquery")
        assert names(table_of(scan, "v")) == [[None, "analytics", "orders"]]

    @pytest.mark.parametrize(
        "written",
        [
            "{{ x }}",
            "orders_{{ x }}",
            "analytics.{{ x }}",
            "analytics.orders_{{ x }}",
            "db.{{ x }}_raw.orders",
            "{% if a %}a.orders{% else %}b.orders{% endif %}",
            "({{ x }})",
            "{{ x }}.orders JOIN y.z",
            "{{ x }}.(((",
        ],
    )
    def test_anywhere_else_it_is_not_known(self, tmp_path, written):
        scan = read(tmp_path, {"v.view.lkml": f"view: v {{\n  sql_table_name: {written} ;;\n}}\n"})
        assert table_of(scan, "v") == {"reads": [], "views": [], "unknown": True}
        assert [u[0] for u in unknowns(scan)] == ["liquid"]


class TestLiquidAsADerivedTablesQualifier:
    """Liquid that stands for whole leading parts of a table's name in a derived table's SQL, or
    for part of them, leaves the rest, read as a partial name, as in a ``sql_table_name``
    (LP-idv). Liquid anywhere else in the SQL leaves its tables unknown. The Liquid is an unknown
    still."""

    @staticmethod
    def scan_of(tmp_path, sql, **options):
        text = f"view: d {{\n  derived_table: {{\n    sql: {sql} ;;\n  }}\n}}\n"
        return read(tmp_path, {"d.view.lkml": text}, **options)

    def test_the_rest_of_the_name_is_read(self, tmp_path):
        sql = (
            "SELECT standard_card_type, COUNT(*) AS n "
            "FROM {{_user_attributes['database']}}.c1_content_latest_metadata_vw GROUP BY 1"
        )
        scan = self.scan_of(tmp_path, sql)
        found = table_of(scan, "d")
        assert names(found) == [[None, None, "c1_content_latest_metadata_vw"]]
        assert found["reads"][0]["prefix"] is True and not found["unknown"]
        assert found["columns"]["standard_card_type"] == [
            [[None, None, "c1_content_latest_metadata_vw"], "standard_card_type"]
        ]
        assert [u[0] for u in unknowns(scan)] == ["liquid"]

    @pytest.mark.parametrize(
        ("sql", "parts"),
        [
            ("SELECT a FROM {{ db }}.analytics.orders", [[None, "analytics", "orders"]]),
            ("SELECT a FROM {{ a }}.{{ b }}_raw.orders", [[None, None, "orders"]]),
            (
                "SELECT a FROM {% if x %}prod{% else %}dev{% endif %}.orders "
                "JOIN {{ s }}.items USING (id)",
                [[None, None, "items"], [None, None, "orders"]],
            ),
        ],
    )
    def test_each_table_s_rest_is_read(self, tmp_path, sql, parts):
        found = table_of(self.scan_of(tmp_path, sql), "d")
        assert sorted(names(found)) == parts
        assert all(r["prefix"] for r in found["reads"]) and not found["unknown"]

    def test_a_table_named_in_full_beside_it_is_read_in_full(self, tmp_path):
        sql = "SELECT a FROM {{ db }}.orders JOIN s.items USING (id)"
        found = table_of(self.scan_of(tmp_path, sql), "d")
        reads = {r["parts"][2]: (r["parts"], bool(r.get("prefix"))) for r in found["reads"]}
        assert reads == {
            "orders": ([None, None, "orders"], True),
            "items": ([None, "s", "items"], False),
        }

    def test_a_cte_of_the_same_name_does_not_hide_it(self, tmp_path):
        sql = "WITH orders AS (SELECT 1 AS a) SELECT a FROM {{ db }}.orders"
        found = table_of(self.scan_of(tmp_path, sql), "d")
        assert names(found) == [[None, None, "orders"]]

    def test_inside_bigquerys_quotes(self, tmp_path):
        sql = "SELECT a FROM `{{ _user_attributes['p'] }}.analytics.orders`"
        found = table_of(self.scan_of(tmp_path, sql, sql_dialect="bigquery"), "d")
        assert names(found) == [[None, "analytics", "orders"]]

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT a FROM db.t WHERE x = {{ _user_attributes['r'] }}",
            "SELECT a FROM db.{{ t }}_orders",
            "SELECT a FROM prod.{{ s }}.orders",
            "SELECT a FROM {{ t }}",
            "SELECT a FROM {{ db }}.orders WHERE x = {% parameter p %}",
            "{{ x }}.orders",
            "SELECT a FROM {{ db }}.orders WHERE (((",
        ],
    )
    def test_anywhere_else_it_is_not_known(self, tmp_path, sql):
        scan = self.scan_of(tmp_path, sql)
        assert table_of(scan, "d") == {"reads": [], "views": [], "unknown": True}
        assert [u[0] for u in unknowns(scan)] == ["liquid"]


class TestNativeDerivedTables:
    """``explore_source`` (D-g): the views of the explore whose fields the columns name."""

    MODEL = (
        'include: "*.view"\n'
        "explore: orders {\n"
        "  join: buyer { from: customers }\n"
        "  join: items {}\n"
        "}\n"
    )
    VIEWS = (
        "view: orders {\n  sql_table_name: s.orders ;;\n}\n"
        "view: customers {\n  sql_table_name: s.customers ;;\n}\n"
        "view: items {\n  sql_table_name: s.items ;;\n}\n"
    )

    def ndt(self, columns: str, explore: str = "orders") -> str:
        return (
            "view: facts {\n  derived_table: {\n"
            f"    explore_source: {explore} {{\n{columns}    }}\n  }}\n}}\n"
        )

    def test_the_views_its_columns_name(self, tmp_path):
        columns = (
            "      column: id {}\n"
            "      column: name { field: buyer.name }\n"
            "      column: total { field: orders.total }\n"
            "      derived_column: rank { sql: ROW_NUMBER() OVER () ;; }\n"
        )
        scan = read(
            tmp_path,
            {
                "shop.model.lkml": self.MODEL,
                "views.view.lkml": self.VIEWS,
                "facts.view.lkml": self.ndt(columns),
            },
        )
        found = table_of(scan, "facts")
        assert found["reads"] == [] and not found["unknown"]
        assert [(v["name"], v["line"], v["how"]) for v in found["views"]] == [
            ("orders", 4, "explore_source"),
            ("customers", 5, "explore_source"),
        ]

    def test_a_view_named_through_view_name(self, tmp_path):
        model = 'include: "*.view"\nexplore: o {\n  view_name: orders\n}\n'
        scan = read(
            tmp_path,
            {
                "shop.model.lkml": model,
                "views.view.lkml": self.VIEWS,
                "facts.view.lkml": self.ndt("      column: id {}\n", "o"),
            },
        )
        assert [v["name"] for v in table_of(scan, "facts")["views"]] == ["orders"]

    def test_a_column_of_a_base_view_named_by_its_view_name(self, tmp_path):
        """explore: o { view_name: orders } names the base view's fields orders.x (LP-v8n)."""
        model = 'include: "*.view"\nexplore: o {\n  view_name: orders\n}\n'
        scan = read(
            tmp_path,
            {
                "shop.model.lkml": model,
                "views.view.lkml": self.VIEWS,
                "facts.view.lkml": self.ndt("      column: id { field: orders.id }\n", "o"),
            },
        )
        found = table_of(scan, "facts")
        assert [v["name"] for v in found["views"]] == ["orders"] and not found["unknown"]

    def test_an_explore_its_models_do_not_have(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "shop.model.lkml": self.MODEL,
                "views.view.lkml": self.VIEWS,
                "facts.view.lkml": self.ndt("      column: id {}\n", "nope"),
            },
        )
        assert table_of(scan, "facts")["unknown"]
        assert unknowns(scan) == [
            (
                "not_literal",
                3,
                "explore_source names the explore 'nope', which no model of this view has",
            )
        ]

    def test_a_view_its_explore_does_not_join(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "shop.model.lkml": self.MODEL,
                "views.view.lkml": self.VIEWS,
                "facts.view.lkml": self.ndt("      column: x { field: nope.x }\n"),
            },
        )
        assert table_of(scan, "facts")["unknown"]
        assert unknowns(scan) == [
            (
                "not_literal",
                4,
                "the column x reads 'nope.x', and the explore 'orders' has no view 'nope'",
            )
        ]

    def test_a_view_in_no_model_is_read_against_every_model(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "shop.model.lkml": 'include: "views.view"\n' + self.MODEL.split("\n", 1)[1],
                "views.view.lkml": self.VIEWS,
                "facts.view.lkml": self.ndt("      column: id {}\n"),
            },
        )
        [facts] = [v for v in scan["views"] if v["name"] == "facts"]
        assert facts["models"] == [] and [v["name"] for v in facts["table"]["views"]] == ["orders"]

    def test_and_with_no_model_at_all(self, tmp_path):
        scan = read(tmp_path, {"facts.view.lkml": self.ndt("      column: id {}\n")})
        assert unknowns(scan) == [
            ("not_literal", 3, "explore_source names the explore 'orders', which no model has")
        ]

    def test_liquid_in_a_field(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "shop.model.lkml": self.MODEL,
                "views.view.lkml": self.VIEWS,
                "facts.view.lkml": self.ndt('      column: x { field: "{{ f }}.x" }\n'),
            },
        )
        assert table_of(scan, "facts")["unknown"]


class TestErrorLines:
    @pytest.mark.parametrize(
        ("errors", "line"),
        [
            ([{"line": 3}], 2),
            ([{"line": 0}], 0),
            ([{"line": "x"}], 0),
            ([], 0),
            ("x", 0),
            (None, 0),
        ],
    )
    def test_the_line_sqlglot_stopped_at(self, errors, line):
        error = ValueError("x")
        error.errors = errors  # type: ignore[attr-defined]
        assert tables._error_line(error) == line


class TestTheDialect:
    TEXT = {"v.view.lkml": "view: v {\n  sql_table_name: `p.d.t` ;;\n}\n"}

    @pytest.mark.parametrize("sort", [False, True])
    def test_the_dbt_adapters(self, tmp_path, sort):
        """The metadata is first as dbt writes it, and after the macros once sorted."""
        found = read(tmp_path, self.TEXT, manifest=manifest(tmp_path, "bigquery", sort))
        assert found["dialect"] == "bigquery" and names(table_of(found, "v")) == [["p", "d", "t"]]

    def test_the_setting_wins(self, tmp_path):
        found = read(
            tmp_path, self.TEXT, manifest=manifest(tmp_path, "postgres"), sql_dialect="BigQuery "
        )
        assert found["dialect"] == "bigquery" and found["problems"] == []

    def test_a_dbt_adapter_named_otherwise_in_sqlglot(self, tmp_path):
        found = read(tmp_path, self.TEXT, sql_dialect="sqlserver")
        assert found["dialect"] == "tsql"

    def test_a_setting_that_is_no_dialect(self, tmp_path):
        found = read(tmp_path, self.TEXT, manifest=manifest(tmp_path, "snowflake"), sql_dialect="x")
        assert found["dialect"] == "snowflake"
        assert found["problems"] == [
            "lineagePilot.looker.sqlDialect is 'x', which is not a SQL dialect LineagePilot "
            "knows; the dbt adapter's is used"
        ]

    @pytest.mark.parametrize("chosen", [None, "", "  ", 7])
    def test_no_setting_and_no_manifest(self, tmp_path, chosen):
        found = read(tmp_path, self.TEXT, sql_dialect=chosen)
        assert found["dialect"] is None and found["problems"] == []


class TestDerivedColumns:
    """Each output column of a derived table, traced to the table columns it comes from (task
    9.4), without a catalog."""

    def columns(self, tmp_path, sql: str) -> Any:
        text = f"view: d {{\n  derived_table: {{ sql: {sql} ;; }}\n}}\nview: a {{}}\n"
        return table_of(read(tmp_path, {"d.view.lkml": text}), "d").get("columns")

    def test_qualified_ctes_and_constants(self, tmp_path):
        sql = (
            "WITH b AS (SELECT o.id, o.amount, o.cid FROM analytics.orders o) "
            "SELECT b.id, SUM(b.amount) AS total, c.name, 1 AS one, COUNT(*) AS n "
            "FROM b JOIN analytics.customers c ON c.id = b.cid GROUP BY 1, 3"
        )
        assert self.columns(tmp_path, sql) == {
            "id": [[[None, "analytics", "orders"], "id"]],
            "total": [[[None, "analytics", "orders"], "amount"]],
            "name": [[[None, "analytics", "customers"], "name"]],
            "one": [],
            "n": [],
        }

    def test_one_table_needs_no_qualifier(self, tmp_path):
        assert self.columns(tmp_path, "SELECT id, amount AS total FROM s.t") == {
            "id": [[[None, "s", "t"], "id"]],
            "total": [[[None, "s", "t"], "amount"]],
        }

    def test_an_unqualified_column_over_two_tables_is_not_traced(self, tmp_path):
        found = self.columns(tmp_path, "SELECT a.id, name FROM s.a a JOIN s.b b ON a.id = b.id")
        assert found == {"id": [[[None, "s", "a"], "id"]], "name": None}

    def test_a_star_passes_columns_on_by_name(self, tmp_path):
        found = self.columns(tmp_path, "WITH b AS (SELECT * FROM s.t) SELECT b.id FROM b")
        assert found == {"id": [[[None, "s", "t"], "id"]]}
        assert self.columns(tmp_path, "SELECT * FROM s.t WHERE x > 1") == {"*": [None, "s", "t"]}

    def test_a_star_over_two_tables_or_a_union_is_not_known(self, tmp_path):
        assert self.columns(tmp_path, "SELECT * FROM s.a JOIN s.b USING (id)") is None
        assert self.columns(tmp_path, "SELECT id FROM s.a UNION ALL SELECT id FROM s.b") is None

    def test_another_views_table_is_that_views(self, tmp_path):
        """A column from ``${a.SQL_TABLE_NAME}`` is a column of a's table, which the linker
        follows through a's own table (LP-vyq)."""
        sql = "SELECT x.id, y.n FROM ${a.SQL_TABLE_NAME} x JOIN s.t y ON x.id = y.id"
        found = self.columns(tmp_path, sql)
        assert found == {"id": [["a", "id"]], "n": [[[None, "s", "t"], "n"]]}
        assert self.columns(tmp_path, "SELECT * FROM ${a.SQL_TABLE_NAME}") == {"*": "a"}

    def test_through_ctes_that_select_a_star_beside_others(self, tmp_path):
        """sqlglot's lineage stops at such a CTE without a schema (LP-f9r)."""
        sql = (
            "WITH v AS (SELECT *, 1 AS k FROM ${a.SQL_TABLE_NAME}), w AS (SELECT * FROM v), "
            "x AS (SELECT *, 2 AS j FROM s.t), y AS (SELECT * FROM x) "
            "SELECT w.id, y.n FROM w JOIN y ON w.id = y.id"
        )
        found = self.columns(tmp_path, sql)
        assert found == {"id": [["a", "id"]], "n": [[[None, "s", "t"], "n"]]}

    @pytest.mark.parametrize(
        "table",
        [
            "${gone.SQL_TABLE_NAME}",  # a view the reader did not find
            "${a.other}",  # another reference
            "s.${a.SQL_TABLE_NAME}",  # in a longer name
        ],
    )
    def test_a_table_that_is_no_views_is_not_traced(self, tmp_path, table):
        assert self.columns(tmp_path, f"SELECT x.id FROM {table} x") == {"id": None}
        assert self.columns(tmp_path, f"SELECT * FROM {table}") is None

    def test_a_cte_read_twice(self, tmp_path):
        sql = (
            "WITH b AS (SELECT o.id FROM s.o o) "
            "SELECT x.id, y.id AS again FROM b x JOIN b y ON x.id = y.id"
        )
        assert self.columns(tmp_path, sql) == {
            "id": [[[None, "s", "o"], "id"]],
            "again": [[[None, "s", "o"], "id"]],
        }

    def test_a_star_of_what_is_not_a_table(self, tmp_path):
        assert self.columns(tmp_path, "SELECT * FROM (SELECT 1 AS one) q") == {"one": []}
        assert self.columns(tmp_path, "SELECT * FROM generate_series(1, 3) g") is None
        assert self.columns(tmp_path, "SELECT g.x FROM generate_series(1, 3) g") == {"x": None}

    def test_a_table_function_names_no_table(self, tmp_path):
        text = "view: d {\n  derived_table: { sql: SELECT * FROM generate_series(1, 3) g ;; }\n}\n"
        assert table_of(read(tmp_path, {"d.view.lkml": text}), "d")["reads"] == []

    def test_over_the_cap_is_not_traced(self, tmp_path, monkeypatch):
        monkeypatch.setattr(tables, "MAX_TRACED_TOTAL", 10)
        assert self.columns(tmp_path, "SELECT id FROM s.t") is None

    def test_lineage_that_fails(self, tmp_path, monkeypatch):
        import sqlglot.lineage

        def fail(*args, **kwargs):
            raise ValueError("no")

        monkeypatch.setattr(sqlglot.lineage, "lineage", fail)
        assert self.columns(tmp_path, "SELECT id FROM s.t") is None


class TestNativeDerivedColumns:
    def test_each_column_names_an_explore_field(self, tmp_path):
        files = {
            "shop.model.lkml": (
                'include: "*.view"\nexplore: orders {\n  join: buyer { from: customers }\n}\n'
            ),
            "views.view.lkml": "view: orders {}\nview: customers {}\n",
            "facts.view.lkml": (
                "view: facts {\n  derived_table: {\n    explore_source: orders {\n"
                "      column: id {}\n      column: name { field: buyer.full_name }\n"
                "      column: bad { field: nope.x }\n"
                "      derived_column: rank { sql: ROW_NUMBER() OVER (ORDER BY id) ;; }\n"
                "      derived_column: label { sql: name || '-' || other ;; }\n"
                "      derived_column: odd { sql: ((( ;; }\n"
                "      derived_column: plain {}\n"
                "      derived_column: deep { sql: (SELECT 1) ;; }\n"
                "    }\n  }\n}\n"
            ),
        }
        found = table_of(read(tmp_path, files), "facts")
        assert found["ndt"] == {
            "id": [["orders", "id"]],
            "name": [["customers", "full_name"]],
            "bad": None,
            "rank": [["orders", "id"]],
            "label": None,
            "odd": None,
            "plain": None,
            "deep": None,
        }


class TestAnExploresOwnTable:
    def test_its_base_view_reads_it_there(self, tmp_path):
        files = {
            "shop.model.lkml": (
                'include: "v.view"\nexplore: v {\n  sql_table_name: archive.orders ;;\n}\n'
                "explore: w {\n  from: v\n}\n"
            ),
            "v.view.lkml": "view: v {\n  sql_table_name: analytics.orders ;;\n}\n",
        }
        scan = read(tmp_path, files)
        [v, w] = scan["explores"]
        assert v["base"] == "v" and v["table"]["reads"][0]["parts"] == [None, "archive", "orders"]
        assert w["base"] == "v" and "table" not in w
