"""Lightdash's SQL is read in the child process, and the linker parses none (LP-1l6)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import sqlglot
from lightdash_graph import ORDERS, lightdash_graph, write_manifest

from lineagepilot_core.graph.ids import column_id
from lineagepilot_core.graph.model import Column, EdgeKind, MetadataGraph
from lineagepilot_core.readers.lightdash import sql as lightdash_sql
from lineagepilot_core.readers.lightdash.link import NOT_READ_SQL, link_lightdash
from lineagepilot_core.readers.lightdash.scan import scan_lightdash
from lineagepilot_core.readers.lightdash.sql import (
    MAX_SQL_CHARS,
    TABLE_COLUMN,
    read_all,
    read_sql,
)
from lineagepilot_core.snapshot import to_dict

T = "lightdash:table.orders"
CHART = """version: 1
name: Revenue
slug: revenue
spaceSlug: shop
tableName: orders
metricQuery:
  exploreName: orders
  metrics: [orders_share]
  additionalMetrics:
    - {name: share, table: orders, type: number, sql: "${orders.total} / 2"}
  customDimensions:
    - {id: big, name: Big, table: orders, type: sql, sql: "${TABLE}.amount > 100"}
chartConfig: {type: table, config: {}}
"""


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def reads(graph: MetadataGraph, ref: str) -> dict[str, str]:
    return {e.downstream: e.confidence.value for e in graph.out_edges(ref, (EdgeKind.CONSUMES,))}


class TestReadSql:
    @pytest.mark.parametrize(
        ("sql", "names"),
        [
            ("${amount}", [{"field": "amount"}]),
            (
                "${buyer.id} = ${orders.customer_id}",
                [{"field": "buyer.id"}, {"field": "orders.customer_id"}],
            ),
            ("${TABLE}.cost * 100", [{"column": "cost"}]),
            ("cost + tax", [{"column": "cost"}, {"column": "tax"}]),
            ("1 + 1", []),
            ("${TABLE}", []),
            ("orders.amount", [{"column": "amount", "table": "orders", "text": "orders.amount"}]),
            ("o.amount", [{"column": "amount", "table": "o", "text": "o.amount"}]),
            # Not a placeholder: a column of that name (it raised IndexError in the linker)
            ("lp_ref_7 + ${id}", [{"column": "lp_ref_7"}, {"field": "id"}]),
        ],
    )
    def test_what_it_names_in_order(self, sql, names):
        assert read_sql(sql, None) == {"sql": sql, "reads": names}

    @pytest.mark.parametrize(
        ("sql", "reason"),
        [
            ("(SELECT 1)", "the SQL has a subquery, so what it reads is not known"),
            ("${a} IN (SELECT id FROM t)", "the SQL has a subquery, so what it reads is not known"),
            ("SUM(((", "the SQL cannot be parsed: ParseError: "),
        ],
    )
    def test_what_cannot_be_read_says_why(self, sql, reason):
        found = read_sql(sql, None)
        assert found["sql"] == sql and found["category"] == "sql"
        assert found["reason"].startswith(reason) and "reads" not in found

    @pytest.mark.parametrize("dialect", [None, "bigquery", "snowflake", "duckdb", "postgres"])
    @pytest.mark.parametrize(
        ("sql", "names"),
        [
            (
                "CASE WHEN ${ld.parameters.fct_tasks.count_grain} = 'day' THEN ${TABLE}.done_day "
                "ELSE ${TABLE}.done_week END",
                [{"column": "done_week"}, {"column": "done_day"}],
            ),
            ("COALESCE(${created}, ${lightdash.parameters.since})", [{"field": "created"}]),
            ("${ld.parameters.limit}", []),
            ("COUNT(CASE WHEN ${lightdash.attributes.region} = region THEN id END)", None),
        ],
    )
    def test_lightdash_s_own_values_are_values_not_reads(self, sql, names, dialect):
        """A parameter or a user attribute is a quoted string in the SQL Lightdash runs, so it
        names no column, in any dialect (LP-l76)."""
        found = read_sql(sql, dialect)
        if names is None:  # in the order the dialect's tree gives them
            assert sorted(r["column"] for r in found["reads"]) == ["id", "region"]
        else:
            assert found["reads"] == names

    def test_in_the_dialect_given(self):
        # BigQuery quotes names with backticks; the generic dialect does not
        assert read_sql("`a b`.c", "bigquery")["reads"] == [
            {"column": "c", "table": "a b", "text": "`a b`.c"}
        ]
        assert "reason" in read_sql("`a b`.c", None)

    def test_once_each_in_order_of_text_and_only_what_the_linker_asks(self):
        texts = ["${b}", "${a}", "${b}", "${TABLE}.plain", "x" * (MAX_SQL_CHARS + 1)]
        assert [r["sql"] for r in read_all(texts, None)] == ["${a}", "${b}"]


class TestTheScan:
    def test_it_reads_the_manifest_s_sql_and_the_charts(self, tmp_path):
        graph = lightdash_graph()
        write_manifest(tmp_path, graph)
        write(tmp_path, "charts/c.yml", CHART)
        scan = scan_lightdash(tmp_path, tmp_path, ["."])
        found = {r["sql"] for r in scan["sql"]}
        # The tables' SQL without its spaces at either end, as tables.py takes it, and the
        # charts' as their files give it; none that is a column named outright
        assert {"${amount}", "${orders.customer_id} = ${buyer.id}", "(SELECT 1)"} <= found
        assert {"${TABLE}.cost * 100", "${orders.total} / 2", "${TABLE}.amount > 100"} <= found
        assert not any(TABLE_COLUMN.fullmatch(s) for s in found)
        assert scan["dialect"] is None and scan["problems"] == []

    def test_in_the_manifest_s_dialect(self, tmp_path):
        graph = lightdash_graph()
        graph.adapter_type = "bigquery"
        scan = scan_lightdash(tmp_path, tmp_path, ["."], write_manifest(tmp_path, graph))
        assert scan["dialect"] == "bigquery"

    def test_a_manifest_given_that_cannot_be_read_is_a_problem(self, tmp_path):
        scan = scan_lightdash(tmp_path, tmp_path, ["."], tmp_path / "missing.json")
        assert scan["sql"] == [] and scan["problems"] == [
            "the manifest could not be read, so the SQL in its models' meta was not read"
        ]

    def test_none_at_the_default_place_is_not(self, tmp_path):
        scan = scan_lightdash(tmp_path, tmp_path, ["."])
        assert scan["sql"] == [] and scan["problems"] == []


class TestTheLinkParsesNothing:
    def test_a_link_with_sqlglot_unable_to_parse_is_the_same(self, tmp_path, monkeypatch):
        graph = lightdash_graph()
        write_manifest(tmp_path, graph)
        write(tmp_path, "charts/c.yml", CHART)
        scan = json.loads(json.dumps(scan_lightdash(tmp_path, tmp_path, ["."])))
        link_lightdash(graph, scan)
        expected = to_dict(graph)

        def refuse(*args, **kwargs):
            raise AssertionError("the linker parsed SQL")

        monkeypatch.setattr(sqlglot, "parse_one", refuse)
        monkeypatch.setattr(sqlglot, "parse", refuse)
        monkeypatch.setattr(sqlglot.Parser, "parse", refuse)
        again = lightdash_graph()
        link_lightdash(again, scan)
        assert to_dict(again) == expected
        assert reads(again, "lightdash:chart.revenue")[f"{T}#total"] == "declared"


class TestSqlNotRead:
    def linked(self, tmp_path, **changes) -> MetadataGraph:
        graph = lightdash_graph()
        write_manifest(tmp_path, graph)
        scan = scan_lightdash(tmp_path, tmp_path, ["."]) | changes
        link_lightdash(graph, scan)
        return graph

    def test_sql_the_child_did_not_read_is_an_unknown(self, tmp_path):
        """As when the manifest has changed since the files were read: the reader reads again
        when a new manifest arrives."""
        graph = self.linked(tmp_path, sql=[])
        [found] = [u for u in graph.unresolved if u.subject == f"{T}#per_order"]
        assert (
            NOT_READ_SQL in found.reason
            and found.reference == "${total} / NULLIF(${order_count}, 0)"
        )
        # It reads its tables whole, as for any SQL that cannot be read
        assert reads(graph, f"{T}#per_order") == {
            ORDERS: "inferred",
            "model.shop.customers": "inferred",
        }

    def test_sql_read_in_another_dialect_is_not_used(self, tmp_path):
        graph = self.linked(tmp_path, dialect="bigquery")
        assert [u for u in graph.unresolved if u.subject == f"{T}#per_order"]

    def test_sql_named_outright_needs_no_reading(self, tmp_path):
        graph = self.linked(tmp_path, sql=[])
        # A metric on a column with no SQL of its own reads the column
        assert reads(graph, f"{T}#total") == {f"{ORDERS}#amount": "declared"}

    @pytest.mark.parametrize(
        "record",
        [
            "not a record",
            {"sql": 7, "reads": []},
            {"sql": "x" * (MAX_SQL_CHARS + 1), "reads": []},
            {"sql": "${amount}"},
            {"sql": "${amount}", "category": "nonsense", "reason": "r"},
            {"sql": "${amount}", "reads": "x"},
            {"sql": "${amount}", "reads": ["x"]},
            {"sql": "${amount}", "reads": [{}]},
            {"sql": "${amount}", "reads": [{"column": "a", "table": "t"}]},
            {"sql": "${amount}", "reads": [{"column": "a", "table": 7, "text": "t.a"}]},
        ],
    )
    def test_a_record_that_is_not_one_is_not_used(self, tmp_path, record):
        graph = self.linked(tmp_path, sql=[record])
        [found] = [u for u in graph.unresolved if u.subject == f"{T}#avg_amount"]
        assert NOT_READ_SQL in found.reason

    def test_a_long_reason_is_clipped(self, tmp_path):
        record = {"sql": "${amount}", "category": "sql", "reason": "r" * 5000}
        graph = self.linked(tmp_path, sql=[record])
        [found] = [u for u in graph.unresolved if u.subject == f"{T}#avg_amount"]
        assert "…" in found.reason and len(found.reason) < 4300


class TestAColumnWhoseNameIsNotAWord:
    def test_its_dimension_s_sql_is_not_read(self, tmp_path):
        """``tables`` writes ``${TABLE}.<column>`` for a column with no SQL of its own: for a name
        like a seed's "Order ID", no manifest has it, and it is the column."""
        graph = lightdash_graph()
        graph.add_column(
            Column(
                column_id(ORDERS, "Order ID", None),
                ORDERS,
                "Order ID",
                data_type="integer",
                meta={"metrics": {"orders": {"type": "count"}}},
            )
        )
        write_manifest(tmp_path, graph)
        link_lightdash(graph, scan_lightdash(tmp_path, tmp_path, ["."]))
        assert reads(graph, f"{T}#orders") == {column_id(ORDERS, "Order ID", None): "declared"}
        assert not [u for u in graph.unresolved if u.subject == f"{T}#orders"]

    def test_lp_ref_as_a_column_is_a_column(self, tmp_path):
        graph = lightdash_graph()
        graph.nodes[ORDERS].meta = {"metrics": {"m": {"type": "number", "sql": "lp_ref_7 + 1"}}}
        write_manifest(tmp_path, graph)
        link_lightdash(graph, scan_lightdash(tmp_path, tmp_path, ["."]))
        [found] = [u for u in graph.unresolved if u.subject == f"{T}#m"]
        assert "has no column 'lp_ref_7'" in found.reason


def test_the_module_needs_no_graph():
    # It runs in the child process, which has the files and the manifest, not the graph
    assert "graph" not in lightdash_sql.__dict__ and "MetadataGraph" not in lightdash_sql.__dict__
