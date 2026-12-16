"""Lightdash in the graph (task 9.5): tables, charts and dashboards, and what impact makes of
them."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from lightdash_graph import CUSTOMERS, ORDERS, STG, lightdash_graph, write_manifest

from lineagepilot_core.analysis import impact
from lineagepilot_core.graph.model import (
    LIGHTDASH,
    EdgeKind,
    LineageState,
    MetadataGraph,
    NodeKind,
    Origin,
)
from lineagepilot_core.readers.lightdash.link import link_lightdash, unlink_lightdash
from lineagepilot_core.readers.lightdash.scan import scan_lightdash

T = "lightdash:table.orders"


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def linked(root: Path, files: dict[str, str], graph: MetadataGraph | None = None) -> MetadataGraph:
    for relative, text in files.items():
        write(root, relative, text)
    graph = graph or lightdash_graph()
    write_manifest(root, graph)
    link_lightdash(graph, scan_lightdash(root, root, ["."]))
    return graph


def reads(graph: MetadataGraph, ref: str) -> dict[str, str]:
    return {e.downstream: e.confidence.value for e in graph.out_edges(ref, (EdgeKind.CONSUMES,))}


def reached(graph: MetadataGraph, target: str) -> dict[str, list[str]]:
    found = impact(graph, [target])
    return {
        n.id: [c.partition("#")[2] for c in n.columns]
        for n in found.nodes.values()
        if n.id.startswith(f"{LIGHTDASH}:")
    }


def chart(slug: str = "revenue", explore: str = "orders", query: str = "", **top: str) -> str:
    extra = "".join(f"{k}: {v}\n" for k, v in top.items())
    return (
        f"version: 1\nname: {slug.title()}\nslug: {slug}\nspaceSlug: shop\ntableName: {explore}\n"
        f"{extra}metricQuery:\n  exploreName: {explore}\n{query}"
        "chartConfig: {type: table, config: {}}\n"
    )


class TestTables:
    @pytest.fixture
    def graph(self, tmp_path) -> MetadataGraph:
        return linked(tmp_path, {})

    def test_a_model_with_lightdash_meta_is_a_table(self, graph):
        node = graph.nodes[T]
        assert (node.kind, node.tool, node.subkind, node.name) == (
            NodeKind.CONSUMER,
            LIGHTDASH,
            "table",
            "orders",
        )
        assert node.file_path == "models/orders.yml" and node.properties == {"model": ORDERS}
        assert "lightdash:table.customers" not in graph.nodes  # by D-i: nothing shows Lightdash
        summary = graph.readers[LIGHTDASH]
        assert summary.analysed and summary.reason is None and summary.files == 0

    def test_its_metrics_and_custom_dimensions_are_its_columns(self, graph):
        columns = {c.name: c.semantic_type for c in graph.columns_of(T)}
        assert columns == {
            "cost": "dimension",
            "notes": "dimension",
            "region_upper": "dimension",
            "amount_band": "dimension",
            "total": "metric",
            "avg_amount": "metric",
            "no_sql": "metric",
            "per_order": "metric",
            "order_count": "metric",
        }

    def test_it_reads_its_model_and_what_its_joins_name(self, graph):
        assert reads(graph, T) == {
            ORDERS: "declared",
            CUSTOMERS: "declared",
            # Through the join's sql_on, which is SQL
            f"{ORDERS}#customer_id": "inferred",
            f"{CUSTOMERS}#id": "inferred",
        }

    def test_what_each_field_reads(self, graph):
        assert reads(graph, f"{T}#total") == {f"{ORDERS}#amount": "declared"}
        assert reads(graph, f"{T}#avg_amount") == {f"{ORDERS}#amount": "inferred"}
        assert reads(graph, f"{T}#cost") == {f"{ORDERS}#cost": "inferred"}
        assert reads(graph, f"{T}#amount_band") == {f"{ORDERS}#amount": "inferred"}
        assert reads(graph, f"{T}#region_upper") == {f"{ORDERS}#region": "inferred"}
        assert reads(graph, f"{T}#per_order") == {
            f"{T}#total": "inferred",
            f"{T}#order_count": "inferred",
        }
        assert reads(graph, f"{T}#order_count") == {
            f"{ORDERS}#id": "inferred",
            f"{ORDERS}#status": "declared",
        }

    def test_sql_it_cannot_read_reads_the_tables_whole(self, graph):
        """As a Looker field does (the owner's decision, 29 November 2026)."""
        assert reads(graph, f"{T}#notes") == {ORDERS: "inferred", CUSTOMERS: "inferred"}
        [found] = [u for u in graph.unresolved if u.subject == f"{T}#notes"]
        assert found.reference == "(SELECT 1)" and "has a subquery" in found.reason
        assert found.evidence.origin is Origin.LIGHTDASH

    def test_a_metric_with_no_sql(self, graph):
        [found] = [u for u in graph.unresolved if u.subject == f"{T}#no_sql"]
        assert "the metric has no sql" in found.reason
        assert graph.consumer_lineage[T].state is LineageState.PARTIAL

    def test_impact_follows_its_fields(self, graph):
        assert reached(graph, f"{ORDERS}#amount") == {
            T: ["amount_band", "avg_amount", "notes", "per_order", "total"]
        }
        assert reached(graph, f"{ORDERS}#ordered_on") == {T: ["notes"]}
        assert reached(graph, f"{STG}#amount")[T][0] == "amount_band"

    def test_a_join_to_a_model_the_project_does_not_have(self, tmp_path):
        graph = lightdash_graph()
        graph.nodes[ORDERS].meta = {"joins": [{"join": "gone", "sql_on": "1 = 1"}]}
        linked(tmp_path, {}, graph)
        [found] = [u for u in graph.unresolved if u.subject == T]
        assert "names the model 'gone'" in found.reason

    def test_a_field_naming_what_the_table_does_not_have(self, tmp_path):
        graph = lightdash_graph()
        graph.nodes[ORDERS].meta = {
            "metrics": {
                "a": {"type": "sum", "sql": "${nothing}"},
                "b": {"type": "sum", "sql": "${elsewhere.x}"},
                "c": {"type": "sum", "sql": "o.amount"},
                "d": {"type": "sum", "sql": "${TABLE}.gone"},
                "e": {"type": "sum", "sql": "x" * 10_001},
                "f": {"type": "sum", "sql": "SUM((("},
            }
        }
        linked(tmp_path, {}, graph)
        reasons = {u.subject.partition("#")[2]: u.reason for u in graph.unresolved}
        assert "names no dimension or metric of orders" in reasons["a"]
        assert "names a table the explore does not have" in reasons["b"]
        assert "names the table alias 'o'" in reasons["c"]
        assert "has no column 'gone'" in reasons["d"]
        assert "over 10,000 characters" in reasons["e"]
        assert "the SQL cannot be parsed" in reasons["f"]

    def test_a_model_s_additional_dimension_lightdash_would_refuse(self, tmp_path):
        graph = lightdash_graph()
        graph.nodes[CUSTOMERS].meta = {"additional_dimensions": {"bad": {"type": "string"}}}
        linked(tmp_path, {}, graph)
        [found] = [u for u in graph.unresolved if u.subject == "lightdash:table.customers"]
        assert found.reference == "additional_dimensions.bad"


QUERY = """\
  dimensions: [orders_order_status, orders_created_at_month, buyer_region, orders_cost]
  metrics: [orders_total, orders_margin]
  sorts: [{fieldId: share, descending: true}]
  tableCalculations:
    - {name: share, displayName: Share, sql: "${orders.total} / 2"}
  additionalMetrics:
    - {name: margin, table: orders, type: sum, sql: "${TABLE}.amount - ${TABLE}.cost"}
  customDimensions:
    - {id: big, name: Big, table: orders, type: sql, sql: "${orders.amount} > 100"}
"""


class TestCharts:
    @pytest.fixture
    def graph(self, tmp_path) -> MetadataGraph:
        return linked(tmp_path, {"lightdash/charts/revenue.yml": chart(query=QUERY)})

    def test_it_reads_each_field_it_names(self, graph):
        node = graph.nodes["lightdash:chart.revenue"]
        assert (node.subkind, node.file_path, node.properties["line"]) == (
            "chart",
            "lightdash/charts/revenue.yml",
            2,
        )
        assert reads(graph, node.id) == {
            f"{ORDERS}#status": "declared",
            f"{ORDERS}#created_at": "declared",
            f"{CUSTOMERS}#region": "declared",
            f"{T}#cost": "declared",
            f"{T}#total": "declared",
            # Its custom metric margin's SQL
            f"{ORDERS}#amount": "inferred",
            f"{ORDERS}#cost": "inferred",
            ORDERS: "declared",
            CUSTOMERS: "declared",
            T: "declared",
        }
        assert graph.consumer_lineage[node.id].state is LineageState.RESOLVED

    def test_impact_reaches_it_by_the_fields_it_reads(self, graph):
        assert "lightdash:chart.revenue" in reached(graph, f"{ORDERS}#status")
        assert "lightdash:chart.revenue" in reached(graph, f"{CUSTOMERS}#region")
        assert "lightdash:chart.revenue" in reached(graph, f"{ORDERS}#amount")
        assert "lightdash:chart.revenue" not in reached(graph, f"{ORDERS}#id")

    def test_a_field_its_explore_does_not_have(self, tmp_path):
        query = "  dimensions: [orders_nothing, orders_status]\n"
        graph = linked(tmp_path, {"charts/c.yml": chart(query=query)})
        found = sorted(
            u.reference for u in graph.unresolved if u.subject == "lightdash:chart.revenue"
        )
        assert found == ["orders_nothing", "orders_status"]  # status is named order_status
        assert graph.consumer_lineage["lightdash:chart.revenue"].state is LineageState.PARTIAL

    def test_a_chart_makes_its_model_a_table(self, tmp_path):
        query = "  dimensions: [customers_name]\n"
        graph = linked(tmp_path, {"charts/c.yml": chart(explore="customers", query=query)})
        assert "lightdash:table.customers" in graph.nodes
        assert reads(graph, "lightdash:chart.revenue")[f"{CUSTOMERS}#name"] == "declared"

    def test_an_explore_of_a_model_s_meta(self, tmp_path):
        query = "  dimensions: [orders_id]\n"
        graph = linked(tmp_path, {"charts/c.yml": chart(explore="orders_alone", query=query)})
        assert reads(graph, "lightdash:chart.revenue")[f"{ORDERS}#id"] == "declared"

    def test_merged_queries(self, tmp_path):
        text = chart(query="  dimensions: [orders_id]\n").replace(
            "chartConfig:",
            "merge:\n  queries:\n    q:\n      explore: customers\n"
            "      dimensions: [customers_name]\n    other:\n      explore: gone\nchartConfig:",
        )
        graph = linked(tmp_path, {"charts/c.yml": text})
        assert f"{CUSTOMERS}#name" in reads(graph, "lightdash:chart.revenue")
        assert "lightdash:table.customers" in graph.nodes

    def test_a_chart_on_another_project_s_model_is_counted(self, tmp_path):
        graph = linked(tmp_path, {"charts/c.yml": chart(explore="elsewhere")})
        assert "lightdash:chart.revenue" not in graph.nodes
        assert graph.readers[LIGHTDASH].unlinked == 1

    def test_a_sql_chart_is_in_every_review(self, tmp_path):
        text = "version: 1\nname: Raw\nslug: raw\nsql: select 1\n"
        graph = linked(tmp_path, {"lightdash/charts/raw.sql.yml": text})
        assert graph.consumer_lineage["lightdash:chart.raw"].state is LineageState.UNKNOWN
        [found] = [u for u in graph.unresolved if u.subject == "lightdash:chart.raw"]
        assert graph.unknown_scope[found] is None
        assert found in impact(graph, [f"{CUSTOMERS}#name"]).unknowns

    def test_custom_fields_it_cannot_read(self, tmp_path):
        query = (
            "  metrics: [orders_bad]\n  dimensions: [odd]\n"
            "  additionalMetrics:\n    - {name: bad, table: orders, type: sum, sql: '(SELECT 1)'}\n"
            "  customDimensions:\n"
            "    - {id: odd, name: Odd, table: orders, type: sql, sql: '${gone.x}'}\n"
        )
        graph = linked(tmp_path, {"charts/c.yml": chart(query=query)})
        assert reads(graph, "lightdash:chart.revenue") == {
            ORDERS: "inferred",
            CUSTOMERS: "inferred",
        }
        assert sorted(
            u.reference for u in graph.unresolved if u.subject.startswith("lightdash:chart")
        ) == [
            "odd",
            "orders_bad",
        ]

    def test_a_bin_reads_its_dimension(self, tmp_path):
        query = (
            "  dimensions: [bins]\n  customDimensions:\n"
            "    - {id: bins, name: Bins, table: orders, type: bin, dimensionId: orders_id}\n"
        )
        graph = linked(tmp_path, {"charts/c.yml": chart(query=query)})
        assert f"{ORDERS}#id" in reads(graph, "lightdash:chart.revenue")


DASHBOARD = """\
version: 1
name: Sales
slug: sales
spaceSlug: shop
tabs: []
tiles:
  - type: saved_chart
    properties: {chartSlug: revenue}
  - type: saved_chart
    properties: {chartSlug: gone}
filters:
  dimensions:
    - target: {fieldId: orders_order_status, tableName: orders}
    - target: {fieldId: buyer_name, tableName: buyer}
    - target: {fieldId: orders_nothing, tableName: orders}
    - target: {fieldId: x_y, tableName: elsewhere}
"""


class TestDashboards:
    def test_its_charts_are_part_of_it_and_it_reads_its_filters(self, tmp_path):
        files = {
            "charts/revenue.yml": chart(query="  dimensions: [orders_id]\n"),
            "charts/owned.yml": chart(
                "owned", query="  dimensions: [orders_id]\n", dashboardSlug="sales"
            ),
            "dashboards/sales.yml": DASHBOARD,
        }
        graph = linked(tmp_path, files)
        node = graph.nodes["lightdash:dashboard.sales"]
        parts = {e.upstream for e in graph.in_edges(node.id, (EdgeKind.PART_OF,))}
        assert parts == {"lightdash:chart.revenue", "lightdash:chart.owned"}
        assert reads(graph, node.id) == {
            f"{ORDERS}#status": "declared",
            f"{CUSTOMERS}#name": "declared",
            ORDERS: "declared",
            CUSTOMERS: "declared",
        }
        [found] = [u for u in graph.unresolved if u.subject == node.id]
        assert found.reference == "orders_nothing"
        assert graph.consumer_lineage[node.id].state is LineageState.PARTIAL
        assert "lightdash:dashboard.sales" in reached(graph, f"{ORDERS}#id")

    def test_one_of_nothing_in_this_project_is_counted(self, tmp_path):
        board = "version: 1\nname: E\nslug: e\nspaceSlug: s\ntabs: []\ntiles: []\n"
        graph = linked(tmp_path, {"dashboards/e.yml": board})
        assert "lightdash:dashboard.e" not in graph.nodes and graph.readers[LIGHTDASH].unlinked == 1


class TestTheSummaryAndTheRest:
    def test_nothing_in_the_workspace_and_no_meta(self, tmp_path):
        graph = lightdash_graph()
        graph.nodes[ORDERS].meta = {}
        for column in graph.columns_of(ORDERS):
            column.meta = {}
        linked(tmp_path, {}, graph)
        summary = graph.readers[LIGHTDASH]
        assert (
            summary.analysed
            and summary.reason == "no Lightdash charts or dashboards found in the workspace"
        )

    def test_folders_set_that_hold_nothing(self, tmp_path):
        graph = lightdash_graph()
        graph.nodes[ORDERS].meta = {}
        for column in graph.columns_of(ORDERS):
            column.meta = {}
        link_lightdash(graph, scan_lightdash(tmp_path, tmp_path, ["bi"]))
        summary = graph.readers[LIGHTDASH]
        assert (
            not summary.analysed
            and "no Lightdash charts or dashboards were found in bi" in summary.reason
        )

    def test_a_whole_file_s_unknown_is_in_every_review(self, tmp_path):
        graph = linked(tmp_path, {"charts/c.yml": "version: 9\nslug: c\n"})
        [found] = [u for u in graph.unresolved if u.reference == "format version"]
        assert found.subject == "lightdash:charts/c.yml" and graph.unknown_scope[found] is None

    def test_an_acknowledged_unknown_is_answered(self, tmp_path):
        write(
            tmp_path,
            ".lineagepilot/lineage.yml",
            "version: 1\nacknowledged:\n  - {file: charts/c.yml}\n",
        )
        graph = linked(tmp_path, {"charts/c.yml": "version: 9\nslug: c\n"})
        assert not [u for u in graph.unresolved if u.reference == "format version"]

    def test_what_linking_finds_is_answered_too(self, tmp_path):
        """LP-zul: a chart's field, by the chart's file, and a table's field from the manifest's
        meta, by the YAML file that documents its model."""
        write(
            tmp_path,
            ".lineagepilot/lineage.yml",
            "version: 1\nacknowledged:\n  - {file: charts/c.yml}\n  - {file: models/orders.yml}\n",
        )
        graph = linked(tmp_path, {"charts/c.yml": chart(query="  dimensions: [orders_nothing]\n")})
        assert not [u for u in graph.unresolved if u.subject == "lightdash:chart.revenue"]
        assert not [u for u in graph.unresolved if u.subject.startswith(f"{T}#")]
        # Answering an unknown does not make what it hides known
        assert graph.consumer_lineage["lightdash:chart.revenue"].state is LineageState.PARTIAL
        assert graph.consumer_lineage[T].state is LineageState.PARTIAL

    def test_a_declared_consumer_takes_its_node_s_place(self, tmp_path):
        write(
            tmp_path,
            ".lineagepilot/lineage.yml",
            "version: 1\nconsumers:\n"
            "  - {id: lightdash:chart.revenue, owner: bi, consumes: ['model.shop.orders#id']}\n"
            "  - {id: lightdash:dashboard.saved, consumes: [model.shop.orders]}\n",
        )
        graph = linked(tmp_path, {"charts/c.yml": chart(query="  dimensions: [orders_nothing]\n")})
        assert graph.nodes["lightdash:chart.revenue"].owner == "bi"
        assert not [u for u in graph.unresolved if u.subject == "lightdash:chart.revenue"]
        assert graph.nodes["lightdash:dashboard.saved"].subkind == "dashboard"

    def test_unlinking_leaves_the_dbt_graph_as_it_was(self, tmp_path):
        before = lightdash_graph().stats()
        graph = linked(
            tmp_path, {"charts/c.yml": chart(query=QUERY), "dashboards/sales.yml": DASHBOARD}
        )
        unlink_lightdash(graph)
        assert (
            graph.stats() == before and graph.consumer_lineage == {} and graph.unknown_scope == {}
        )

    def test_reading_again_gives_the_same(self, tmp_path):
        graph = linked(
            tmp_path, {"charts/c.yml": chart(query=QUERY), "dashboards/sales.yml": DASHBOARD}
        )
        once = graph.stats()
        link_lightdash(graph, scan_lightdash(tmp_path, tmp_path, ["."]))
        assert graph.stats() == once


class TestAScanIsChecked:
    def link(self, **scan: Any) -> MetadataGraph:
        graph = lightdash_graph()
        link_lightdash(graph, scan)
        return graph

    @pytest.mark.parametrize(
        "record",
        [
            {"slug": 7, "file": "c.yml"},
            {"slug": "c", "file": ""},
            {"slug": "c", "file": "c.yml", "explore": 7},
        ],
    )
    def test_a_bad_chart_is_not_a_node(self, record):
        graph = self.link(charts=[record])
        assert not [n for n in graph.nodes.values() if n.subkind == "chart"]

    def test_bad_reads_read_nothing(self):
        record = {
            "slug": "c",
            "file": "c.yml",
            "line": 1,
            "explore": "orders",
            "fields": [{"id": 7, "line": 1}, {"id": "orders_id"}, "x"],
            "references": [{"name": 7, "line": 1}],
            "custom_metrics": [{"name": 7}, {"name": "m", "table": "orders"}],
            "custom_dimensions": [{"id": 7}],
            "merged": [{"explore": 7}],
            "calculations": "x",
        }
        graph = self.link(charts=[record])
        assert reads(graph, "lightdash:chart.c") == {}

    def test_a_bad_unknown_is_left_out(self):
        record = {"category": "nope", "reason": "r", "file": "f", "line": 1, "subject": None}
        other = {"category": "sql", "reason": "r", "file": "f", "line": 1, "subject": "looker:x"}
        graph = self.link(unknowns=[record, other])
        assert not [u for u in graph.unresolved if u.reason.startswith("f:1:")]
