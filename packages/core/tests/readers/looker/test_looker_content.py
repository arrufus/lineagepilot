"""Fields, explores and LookML dashboards in the graph (task 9.4), and what impact makes of them."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from lineagepilot_core.analysis import impact
from lineagepilot_core.graph.model import (
    LOOKER,
    Column,
    Confidence,
    EdgeKind,
    Evidence,
    LineageState,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
)
from lineagepilot_core.readers.looker.link import link_looker, unlink_looker
from lineagepilot_core.readers.looker.scan import scan_looker

DECLARED = Evidence(Origin.MANIFEST, Confidence.DECLARED)
INFERRED = Evidence(Origin.COMPILED_SQL, Confidence.INFERRED)
ORDERS, CUSTOMERS, STG = "model.shop.orders", "model.shop.customers", "model.shop.stg_orders"
MODELS = {
    ORDERS: ("db.analytics.orders", ("id", "amount", "customer_id", "created_at", "status")),
    CUSTOMERS: ("db.analytics.customers", ("id", "name", "region")),
    STG: ("db.staging.stg_orders", ("id", "amount")),
}
MODEL_FILE = 'include: "*.view"\ninclude: "*.dashboard"\n'
# A view of a table that is not dbt's
OTHER_VIEW = (
    "view: other {\n  sql_table_name: elsewhere.thing ;;\n  measure: count { type: count }\n}\n"
)


def dbt_graph() -> MetadataGraph:
    graph = MetadataGraph()
    for node_id, (relation, columns) in MODELS.items():
        graph.add_node(Node(node_id, NodeKind.MODEL, node_id.rsplit(".", 1)[-1]))
        graph.add_node(Node(f"relation:{relation}", NodeKind.RELATION, relation))
        graph.add_edge(EdgeKind.MATERIALISES, node_id, f"relation:{relation}", DECLARED)
        for column in columns:
            graph.add_column(Column(f"{node_id}#{column}", node_id, column))
    graph.add_edge(EdgeKind.DEPENDS_ON, STG, ORDERS, DECLARED)
    graph.add_edge(EdgeKind.DERIVES, f"{STG}#amount", f"{ORDERS}#amount", INFERRED)
    return graph


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def linked(root: Path, files: dict[str, str], graph: MetadataGraph | None = None) -> MetadataGraph:
    for relative, text in {"shop.model.lkml": MODEL_FILE, **files}.items():
        write(root, relative, text)
    graph = graph or dbt_graph()
    link_looker(graph, scan_looker(root, root, ["."]))
    return graph


def reads(graph: MetadataGraph, ref: str) -> dict[str, str]:
    return {e.downstream: e.confidence.value for e in graph.out_edges(ref, (EdgeKind.CONSUMES,))}


def reached(graph: MetadataGraph, target: str) -> dict[str, list[str]]:
    """What a change to ``target`` reaches of Looker's, with the fields of each."""
    found = impact(graph, [target])
    return {
        n.id: [c.partition("#")[2] for c in n.columns]
        for n in found.nodes.values()
        if n.id.startswith(f"{LOOKER}:")
    }


ORDERS_VIEW = """\
view: orders {
  sql_table_name: analytics.orders ;;
  dimension: id { primary_key: yes }
  dimension: customer_id {}
  dimension_group: created {
    type: time
    timeframes: [date, month]
    sql: ${TABLE}.created_at ;;
  }
  dimension: amount { sql: ${TABLE}.amount ;; }
  measure: total { type: sum sql: ${amount} ;; }
  measure: per_customer { type: number sql: ${total} / NULLIF(${customers.count}, 0) ;; }
  measure: odd { type: sum sql: {% if x %}${TABLE}.status{% endif %} ;; }
  measure: count { type: count }
}
view: customers {
  sql_table_name: analytics.customers ;;
  dimension: id {}
  dimension: name {}
  dimension: lost { sql: ${TABLE}.nope ;; }
  measure: count { type: count }
}
"""


class TestFields:
    @pytest.fixture
    def graph(self, tmp_path) -> MetadataGraph:
        return linked(tmp_path, {"views.view.lkml": ORDERS_VIEW})

    def test_each_field_is_a_column_of_its_view(self, graph):
        columns = {
            c.name: (c.semantic_type, c.data_type) for c in graph.columns_of("looker:view.orders")
        }
        assert columns == {
            "id": ("dimension", None),
            "customer_id": ("dimension", None),
            "created": ("dimension_group", "time"),
            "amount": ("dimension", None),
            "total": ("measure", "sum"),
            "per_customer": ("measure", "number"),
            "odd": ("measure", "sum"),
            "count": ("measure", "count"),
        }

    def test_a_field_reads_the_columns_of_its_table(self, graph):
        assert reads(graph, "looker:view.orders#amount") == {f"{ORDERS}#amount": "heuristic"}
        assert reads(graph, "looker:view.orders#created") == {f"{ORDERS}#created_at": "heuristic"}
        assert reads(graph, "looker:view.orders#count") == {}

    def test_a_field_reads_the_fields_it_names(self, graph):
        assert reads(graph, "looker:view.orders#total") == {"looker:view.orders#amount": "inferred"}
        assert reads(graph, "looker:view.orders#per_customer") == {
            "looker:view.orders#total": "inferred",
            "looker:view.customers#count": "inferred",
        }
        # And at node level, so traversal by model sees it
        assert reads(graph, "looker:view.orders")["looker:view.customers"] == "inferred"

    def test_one_it_cannot_read_reads_its_table_whole(self, graph):
        """The owner's decision, 29 November 2026."""
        assert reads(graph, "looker:view.orders#odd") == {ORDERS: "heuristic"}

    def test_a_column_the_model_does_not_list_is_an_unknown_and_partial(self, graph):
        [found] = [u for u in graph.unresolved if u.subject == "looker:view.customers#lost"]
        assert found.reference == "customers.nope"
        assert "has no column 'nope' in the catalog or the docs" in found.reason
        assert found.reason.startswith("views.view.lkml:20: ")
        status = graph.consumer_lineage["looker:view.customers"]
        assert (
            status.state is LineageState.PARTIAL and status.reason == "1 reference did not resolve"
        )
        assert graph.consumer_lineage["looker:view.orders"].state is LineageState.RESOLVED

    def test_impact_follows_fields_column_by_column(self, graph):
        assert reached(graph, f"{ORDERS}#amount") == {
            "looker:view.orders": ["amount", "odd", "per_customer", "total"],
        }
        assert reached(graph, f"{ORDERS}#created_at") == {"looker:view.orders": ["created", "odd"]}
        # Through dbt's own lineage, too
        assert reached(graph, f"{STG}#amount")["looker:view.orders"][0] == "amount"

    def test_a_change_to_a_column_no_field_reads(self, graph):
        """Only the field that reads its table whole is reached."""
        assert reached(graph, f"{ORDERS}#status") == {"looker:view.orders": ["odd"]}
        assert reached(graph, f"{CUSTOMERS}#region") == {}

    def test_the_whole_model_reaches_every_view_that_reads_it(self, graph):
        assert set(reached(graph, ORDERS)) == {"looker:view.orders"}


class TestReferences:
    def test_a_timeframe_names_its_group(self, tmp_path):
        text = ORDERS_VIEW.replace(
            "measure: count { type: count }\n}\nview: customers",
            "measure: count { type: count }\n"
            "  dimension: label { sql: ${created_month} || ${created_week} ;; }\n"
            "}\nview: customers",
        )
        graph = linked(tmp_path, {"views.view.lkml": text})
        assert reads(graph, "looker:view.orders#label") == {
            "looker:view.orders#created": "inferred"
        }
        [found] = [u for u in graph.unresolved if u.subject == "looker:view.orders#label"]
        assert found.reference == "orders.created_week"
        assert "the view orders has no field 'created_week'" in found.reason

    def test_a_join_alias_names_its_view(self, tmp_path):
        files = {
            "shop.model.lkml": MODEL_FILE
            + "explore: orders {\n  join: buyer { from: customers }\n}\n",
            "views.view.lkml": ORDERS_VIEW.replace("${customers.count}", "${buyer.count}"),
        }
        graph = linked(tmp_path, files)
        assert "looker:view.customers#count" in reads(graph, "looker:view.orders#per_customer")

    def test_a_view_the_reader_did_not_find(self, tmp_path):
        text = ORDERS_VIEW.replace("${customers.count}", "${gone.count}")
        graph = linked(tmp_path, {"views.view.lkml": text})
        [found] = [u for u in graph.unresolved if u.subject == "looker:view.orders#per_customer"]
        assert found.reference == "${gone.count}"

    def test_a_view_of_other_tables_is_skipped(self, tmp_path):
        text = ORDERS_VIEW + OTHER_VIEW
        text = text.replace("${customers.count}", "${other.count}")
        graph = linked(tmp_path, {"views.view.lkml": text})
        assert reads(graph, "looker:view.orders#per_customer") == {
            "looker:view.orders#total": "inferred"
        }
        assert not [u for u in graph.unresolved if u.subject == "looker:view.orders#per_customer"]

    def test_a_field_with_no_sql_reads_its_own_column(self, tmp_path):
        """As sure as its table's name: a full name is inferred."""
        text = (
            "view: orders {\n  sql_table_name: db.analytics.orders ;;\n  dimension: status {}\n}\n"
        )
        graph = linked(tmp_path, {"views.view.lkml": text})
        assert reads(graph, "looker:view.orders#status") == {f"{ORDERS}#status": "inferred"}


class TestDerivedTables:
    def view(self, sql: str, field: str = "dimension: x { sql: ${TABLE}.total ;; }") -> str:
        return f"view: facts {{\n  derived_table: {{ sql: {sql} ;; }}\n  {field}\n}}\n"

    def test_a_field_reads_the_column_its_output_is_traced_to(self, tmp_path):
        sql = "SELECT o.id, SUM(o.amount) AS total FROM analytics.orders o GROUP BY 1"
        graph = linked(tmp_path, {"facts.view.lkml": self.view(sql)})
        assert reads(graph, "looker:view.facts#x") == {f"{ORDERS}#amount": "heuristic"}
        assert reached(graph, f"{ORDERS}#amount") == {"looker:view.facts": ["x"]}
        assert reached(graph, f"{ORDERS}#status") == {}

    def test_a_star_passes_the_tables_columns_on(self, tmp_path):
        view = self.view(
            "SELECT * FROM db.analytics.orders", "dimension: x { sql: ${TABLE}.status ;; }"
        )
        graph = linked(tmp_path, {"facts.view.lkml": view})
        assert reads(graph, "looker:view.facts#x") == {f"{ORDERS}#status": "inferred"}

    def test_an_output_that_cannot_be_traced(self, tmp_path):
        sql = "SELECT o.id, total FROM analytics.orders o JOIN analytics.customers c ON c.id = o.id"
        graph = linked(tmp_path, {"facts.view.lkml": self.view(sql)})
        assert reads(graph, "looker:view.facts#x") == {ORDERS: "heuristic", CUSTOMERS: "heuristic"}
        [found] = [u for u in graph.unresolved if u.subject == "looker:view.facts#x"]
        assert found.reference == "${TABLE}.total"
        assert "cannot be traced to dbt's columns" in found.reason
        assert graph.consumer_lineage["looker:view.facts"].state is LineageState.RESOLVED

    def test_a_column_the_sql_does_not_output(self, tmp_path):
        graph = linked(
            tmp_path, {"facts.view.lkml": self.view("SELECT o.id FROM analytics.orders o")}
        )
        assert reads(graph, "looker:view.facts#x") == {ORDERS: "heuristic"}

    def test_a_partial_name_several_relations_end_with(self, tmp_path):
        graph = dbt_graph()
        graph.add_node(Node("relation:db.other.orders", NodeKind.RELATION, "orders"))
        sql = "SELECT o.amount AS total FROM orders o JOIN analytics.customers c ON c.id = o.id"
        linked(tmp_path, {"facts.view.lkml": self.view(sql)}, graph)
        assert reads(graph, "looker:view.facts#x") == {CUSTOMERS: "heuristic"}

    def test_a_native_derived_table_reads_its_explores_fields(self, tmp_path):
        files = {
            "shop.model.lkml": MODEL_FILE
            + "explore: orders {\n  join: buyer { from: customers }\n}\n",
            "views.view.lkml": ORDERS_VIEW,
            "facts.view.lkml": (
                "view: facts {\n  derived_table: {\n    explore_source: orders {\n"
                "      column: total {}\n      column: who { field: buyer.name }\n"
                '      column: unknown { field: "buyer.{% if a %}name{% endif %}" }\n'
                "    }\n  }\n"
                "  dimension: who { sql: ${TABLE}.who ;; }\n"
                "  measure: total { type: sum sql: ${TABLE}.total ;; }\n"
                "  dimension: missing { sql: ${TABLE}.missing ;; }\n}\n"
            ),
        }
        graph = linked(tmp_path, files)
        assert reads(graph, "looker:view.facts#who") == {"looker:view.customers#name": "inferred"}
        assert reads(graph, "looker:view.facts#total") == {"looker:view.orders#total": "inferred"}
        assert reads(graph, "looker:view.facts#missing") == {
            "looker:view.orders": "inferred",
            "looker:view.customers": "inferred",
        }
        assert set(reached(graph, f"{CUSTOMERS}#name")) == {
            "looker:view.customers",
            "looker:view.facts",
            "looker:explore.shop.orders",
        }

    def test_a_view_of_another_views_table(self, tmp_path):
        text = (
            ORDERS_VIEW
            + "view: copy {\n  sql_table_name: ${orders.SQL_TABLE_NAME} ;;\n  dimension: x {}\n}\n"
        )
        graph = linked(tmp_path, {"views.view.lkml": text})
        assert reads(graph, "looker:view.copy#x") == {"looker:view.orders": "inferred"}
        assert "looker:view.copy" in reached(graph, f"{ORDERS}#amount")

    NDT = (
        "view: step1 {\n  derived_table: {\n    explore_source: orders {\n"
        "      column: total {}\n      column: Who { field: buyer.name }\n    }\n  }\n"
        "  dimension: who {}\n}\n"
    )

    def over(self, table: str, sql: str, *fields: str) -> str:
        return (
            "view: step2 {\n"
            f"  derived_table: {{ sql: {sql} FROM ${{{table}.SQL_TABLE_NAME}} o ;; }}\n"
            + "".join(f"  dimension: {f} {{}}\n" for f in fields)
            + "}\n"
        )

    def ndt_files(self, view: str) -> dict[str, str]:
        return {
            "shop.model.lkml": MODEL_FILE
            + "explore: orders {\n  join: buyer { from: customers }\n}\n",
            "views.view.lkml": ORDERS_VIEW,
            "facts.view.lkml": self.NDT + view,
        }

    def test_a_derived_table_over_a_native_derived_tables_table(self, tmp_path):
        """Each column reads the explore field the native derived table's column reads (LP-vyq).
        A column the SQL names is found by its name with case folded."""
        sql = "SELECT who, total, ROW_NUMBER() OVER (ORDER BY total DESC) AS rank, other"
        view = self.over("step1", sql, "who", "total", "rank", "other")
        graph = linked(tmp_path, self.ndt_files(view))
        assert reads(graph, "looker:view.step2#who") == {"looker:view.customers#name": "inferred"}
        assert reads(graph, "looker:view.step2#total") == {"looker:view.orders#total": "inferred"}
        assert reads(graph, "looker:view.step2#rank") == {"looker:view.orders#total": "inferred"}
        assert not [
            u
            for u in graph.unresolved
            if u.subject in ("looker:view.step2#who", "looker:view.step2#total")
        ]
        # other reads customers whole, below
        assert sorted(reached(graph, f"{CUSTOMERS}#name")["looker:view.step2"]) == ["other", "who"]
        assert sorted(reached(graph, f"{ORDERS}#amount")["looker:view.step2"]) == [
            "other",
            "rank",
            "total",
        ]
        # A column the native derived table does not have reads its tables whole, as before
        assert reads(graph, "looker:view.step2#other") == {
            "looker:view.orders": "inferred",
            "looker:view.customers": "inferred",
        }
        [found] = [u for u in graph.unresolved if u.subject == "looker:view.step2#other"]
        assert "cannot be traced to dbt's columns" in found.reason

    def test_a_derived_table_over_another_views_dbt_table(self, tmp_path):
        """Through orders' table, analytics.orders, which is the end of dbt's name for it."""
        view = self.over("orders", "SELECT o.status AS state, o.amount", "state", "amount")
        graph = linked(tmp_path, {"views.view.lkml": ORDERS_VIEW + view})
        assert reads(graph, "looker:view.step2#state") == {f"{ORDERS}#status": "heuristic"}
        assert reads(graph, "looker:view.step2#amount") == {f"{ORDERS}#amount": "heuristic"}
        star = "view: copy {\n  derived_table: { sql: SELECT * FROM ${orders.SQL_TABLE_NAME} ;; }\n"
        star += "  dimension: status {}\n}\n"
        graph = linked(tmp_path, {"views.view.lkml": ORDERS_VIEW + star})
        assert reads(graph, "looker:view.copy#status") == {f"{ORDERS}#status": "heuristic"}

    def test_views_that_read_each_others_tables(self, tmp_path):
        text = (
            "view: a {\n  derived_table: { sql: SELECT x FROM ${b.SQL_TABLE_NAME} ;; }\n"
            "  dimension: x {}\n}\n"
            "view: b {\n  derived_table: {\n    sql: SELECT t.x FROM ${a.SQL_TABLE_NAME} t\n"
            "      JOIN analytics.orders o ON TRUE ;;\n  }\n  dimension: x {}\n}\n"
        )
        graph = linked(tmp_path, {"v.view.lkml": text})
        for view in ("a", "b"):
            [found] = [u for u in graph.unresolved if u.subject == f"looker:view.{view}#x"]
            assert "cannot be traced" in found.reason
        # Each reads its own view's tables whole, as before: never its own view
        assert reads(graph, "looker:view.a#x") == {"looker:view.b": "inferred"}
        assert reads(graph, "looker:view.b#x") == {ORDERS: "heuristic", "looker:view.a": "inferred"}

    def test_a_derived_table_over_a_view_whose_table_cannot_be_known(self, tmp_path):
        text = "view: v {\n  sql_table_name: {{ t }} ;;\n  dimension: x {}\n}\n"
        graph = linked(tmp_path, {"v.view.lkml": text + self.over("v", "SELECT o.x", "x")})
        assert reads(graph, "looker:view.step2#x") == {"looker:view.v": "inferred"}
        [found] = [u for u in graph.unresolved if u.subject == "looker:view.step2#x"]
        assert "cannot be traced" in found.reason

    def test_a_derived_table_over_a_view_of_other_tables(self, tmp_path):
        view = self.over("other", "SELECT o.count AS n", "n")
        graph = linked(tmp_path, {"views.view.lkml": ORDERS_VIEW + OTHER_VIEW + view})
        assert "looker:view.step2" not in graph.nodes  # it reads nothing of dbt

    def test_a_view_whose_table_cannot_be_known(self, tmp_path):
        text = "view: v {\n  sql_table_name: {{ t }} ;;\n  dimension: x {}\n}\n"
        graph = linked(tmp_path, {"v.view.lkml": text})
        status = graph.consumer_lineage["looker:view.v"]
        assert status.state is LineageState.UNKNOWN and status.reason == "its table is not known"
        assert reads(graph, "looker:view.v#x") == {}

    def test_an_explores_own_table(self, tmp_path):
        files = {
            "shop.model.lkml": MODEL_FILE
            + "explore: v {\n  sql_table_name: analytics.customers ;;\n}\n",
            "v.view.lkml": (
                "view: v {\n  sql_table_name: analytics.orders ;;\n  dimension: id {}\n}\n"
            ),
        }
        graph = linked(tmp_path, files)
        assert reads(graph, "looker:view.v") == {ORDERS: "heuristic", CUSTOMERS: "heuristic"}
        assert reads(graph, "looker:view.v#id") == {
            f"{ORDERS}#id": "heuristic",
            f"{CUSTOMERS}#id": "heuristic",
        }


class TestExplores:
    MODEL = MODEL_FILE + (
        "explore: orders {\n  join: customers {}\n  join: other {}\n}\n"
        "explore: base {\n  extension: required\n}\n"
        "explore: elsewhere {\n  from: other\n}\n"
        "explore: lost {\n  join: gone {}\n}\n"
    )
    VIEWS = ORDERS_VIEW + "view: other {\n  sql_table_name: elsewhere.thing ;;\n}\n"

    @pytest.fixture
    def graph(self, tmp_path) -> MetadataGraph:
        return linked(tmp_path, {"shop.model.lkml": self.MODEL, "views.view.lkml": self.VIEWS})

    def test_each_view_of_the_graph_is_part_of_it(self, graph):
        node = graph.nodes["looker:explore.shop.orders"]
        assert (node.kind, node.subkind, node.name, node.properties["model"]) == (
            NodeKind.CONSUMER,
            "explore",
            "orders",
            "shop",
        )
        parts = {
            e.upstream: e.confidence.value for e in graph.in_edges(node.id, (EdgeKind.PART_OF,))
        }
        assert parts == {"looker:view.orders": "declared", "looker:view.customers": "declared"}

    def test_explores_of_no_view_of_the_graph(self, graph):
        explores = sorted(n.id for n in graph.nodes.values() if n.subkind == "explore")
        assert explores == ["looker:explore.shop.orders"]
        assert graph.readers[LOOKER].unlinked == 2  # the view other, and the explore elsewhere

    def test_a_view_the_reader_did_not_find(self, graph):
        found = sorted(
            u.reason for u in graph.unresolved if u.subject == "looker:explore.shop.lost"
        )
        assert len(found) == 2
        assert "its base view names the view 'lost', which the reader did not find" in found[0]
        assert "its join 'gone' names the view 'gone', which the reader did not find" in found[1]

    def test_a_change_to_a_field_reaches_its_explores(self, graph):
        assert "looker:explore.shop.orders" in reached(graph, f"{CUSTOMERS}#name")


DASHBOARD = """\
- dashboard: sales
  elements:
  - name: totals
    model: shop
    explore: orders
    fields: [orders.created_month, orders.total]
  - name: names
    model: shop
    explore: orders
    fields: [customers.name, customers.nothing, other.count]
"""


class TestDashboards:
    @pytest.fixture
    def graph(self, tmp_path) -> MetadataGraph:
        files = {
            "shop.model.lkml": MODEL_FILE
            + "explore: orders {\n  join: customers {}\n  join: other {}\n}\n",
            "views.view.lkml": ORDERS_VIEW + OTHER_VIEW,
            "sales.dashboard.lookml": DASHBOARD,
        }
        return linked(tmp_path, files)

    def test_it_reads_the_fields_it_names(self, graph):
        node = graph.nodes["looker:dashboard.sales"]
        assert (node.subkind, node.file_path, node.properties["line"]) == (
            "dashboard",
            "sales.dashboard.lookml",
            0,
        )
        assert reads(graph, node.id) == {
            "looker:view.orders#created": "inferred",
            "looker:view.orders#total": "inferred",
            "looker:view.customers#name": "inferred",
            "looker:view.orders": "inferred",
            "looker:view.customers": "inferred",
        }

    def test_a_field_its_view_does_not_have(self, graph):
        [found] = [u for u in graph.unresolved if u.subject == "looker:dashboard.sales"]
        assert found.reference == "customers.nothing"
        assert (
            found.reason == "sales.dashboard.lookml:10: the view customers has no field 'nothing'"
        )
        assert graph.consumer_lineage["looker:dashboard.sales"].state is LineageState.PARTIAL

    def test_impact_reaches_it_by_the_fields_it_reads(self, graph):
        assert "looker:dashboard.sales" in reached(graph, f"{ORDERS}#amount")
        assert "looker:dashboard.sales" in reached(graph, f"{CUSTOMERS}#name")
        assert "looker:dashboard.sales" not in reached(graph, f"{ORDERS}#customer_id")

    def test_one_that_reads_what_cannot_be_seen_is_in_every_review(self, tmp_path):
        board = "- dashboard: x\n  elements:\n" + (
            "  - {name: e, model: shop, explore: nope, fields: [a.b]}\n"
        )
        graph = linked(tmp_path, {"views.view.lkml": ORDERS_VIEW, "x.dashboard.lookml": board})
        status = graph.consumer_lineage["looker:dashboard.x"]
        assert status.state is LineageState.UNKNOWN
        [found] = [u for u in graph.unresolved if u.subject == "looker:dashboard.x"]
        assert graph.unknown_scope[found] is None
        assert found in impact(graph, [f"{CUSTOMERS}#region"]).unknowns

    def test_one_of_other_tables_is_counted(self, tmp_path):
        board = (
            "- dashboard: x\n  elements:\n"
            "  - {name: e, model: shop, explore: other, fields: [other.count]}\n"
        )
        files = {
            "shop.model.lkml": MODEL_FILE + "explore: other {}\n",
            "views.view.lkml": OTHER_VIEW,
            "x.dashboard.lookml": board,
        }
        graph = linked(tmp_path, files)
        assert "looker:dashboard.x" not in graph.nodes
        assert graph.readers[LOOKER].unlinked == 3  # the view, the explore and the dashboard

    def test_one_that_must_be_extended_is_not_a_node(self, tmp_path):
        board = "- dashboard: x\n  extension: required\n"
        graph = linked(tmp_path, {"views.view.lkml": ORDERS_VIEW, "x.dashboard.lookml": board})
        assert "looker:dashboard.x" not in graph.nodes


class TestDeclaredConsumers:
    def annotate(self, root: Path, consumers: str) -> None:
        write(root, ".lineagepilot/lineage.yml", f"version: 1\nconsumers:\n{consumers}")

    def test_one_with_a_nodes_id_takes_its_place(self, tmp_path):
        self.annotate(
            tmp_path,
            "  - id: looker:view.customers\n    owner: bi\n    consumes:\n"
            "      - model.shop.customers#region\n",
        )
        graph = linked(tmp_path, {"views.view.lkml": ORDERS_VIEW})
        node = graph.nodes["looker:view.customers"]
        assert node.owner == "bi"
        assert reads(graph, node.id)[f"{CUSTOMERS}#region"] == "declared"
        # The reader's unknowns about it are answered
        assert not [u for u in graph.unresolved if u.subject.startswith("looker:view.customers")]
        assert graph.consumer_lineage[node.id].state is LineageState.RESOLVED
        assert "looker:view.customers" in reached(graph, f"{CUSTOMERS}#region")

    def test_one_that_reads_a_whole_node(self, tmp_path):
        self.annotate(tmp_path, "  - id: looker:view.orders\n    consumes: [model.shop.orders]\n")
        graph = linked(tmp_path, {"views.view.lkml": ORDERS_VIEW})
        assert "looker:view.orders" not in graph.consumer_lineage

    def test_one_the_reader_did_not_find_is_made(self, tmp_path):
        self.annotate(
            tmp_path,
            "  - id: looker:dashboard.in_the_instance\n    consumes:\n"
            "      - model.shop.orders#amount\n      - model.shop.nothing\n",
        )
        graph = linked(tmp_path, {})
        node = graph.nodes["looker:dashboard.in_the_instance"]
        assert (node.tool, node.subkind, node.name, node.file_path) == (
            LOOKER,
            "dashboard",
            "dashboard.in_the_instance",
            ".lineagepilot/lineage.yml",
        )
        assert reads(graph, node.id) == {f"{ORDERS}#amount": "declared", ORDERS: "declared"}
        [found] = graph.unresolved
        assert found.subject == node.id and found.evidence.origin is Origin.ANNOTATION
        summary = graph.readers[LOOKER]
        assert summary.analysed and summary.consumers == 1

    def test_an_explore_declared_to_read_columns(self, tmp_path):
        self.annotate(
            tmp_path, "  - id: looker:explore.shop.orders\n    consumes: [model.shop.orders#id]\n"
        )
        files = {
            "shop.model.lkml": MODEL_FILE + "explore: orders {}\n",
            "views.view.lkml": ORDERS_VIEW,
        }
        graph = linked(tmp_path, files)
        status = graph.consumer_lineage["looker:explore.shop.orders"]
        assert status.state is LineageState.RESOLVED

    def test_unlinking_takes_them_out(self, tmp_path):
        self.annotate(tmp_path, "  - id: looker:dashboard.x\n    consumes: [model.shop.gone]\n")
        graph = linked(tmp_path, {"views.view.lkml": ORDERS_VIEW})
        unlink_looker(graph)
        assert graph.stats() == dbt_graph().stats() and graph.consumer_lineage == {}

    def test_the_airflow_linker_leaves_them_alone(self, tmp_path):
        from lineagepilot_core.readers.common.declared import link_declared

        self.annotate(tmp_path, "  - id: looker:dashboard.x\n    consumes: [model.shop.orders]\n")
        graph = linked(tmp_path, {})
        before = graph.stats()
        entry = {"id": "looker:dashboard.x", "tool": LOOKER, "name": "x", "consumes": []}
        other = {"id": "tableau:wb", "tool": "tableau", "name": "wb", "consumes": []}
        assert link_declared(graph, [entry, other], None) == 1
        assert "looker:dashboard.x" in graph.nodes and "tableau:wb" in graph.nodes
        assert graph.stats()["nodes"] == before["nodes"] + 1


class TestUnlink:
    def test_it_leaves_the_dbt_graph_as_it_was(self, tmp_path):
        files = {
            "shop.model.lkml": MODEL_FILE + "explore: orders {\n  join: customers {}\n}\n",
            "views.view.lkml": ORDERS_VIEW,
            "sales.dashboard.lookml": DASHBOARD,
        }
        graph = linked(tmp_path, files)
        assert graph.consumer_lineage and graph.columns_of("looker:view.orders")
        unlink_looker(graph)
        assert graph.stats() == dbt_graph().stats() and graph.consumer_lineage == {}

    def test_reading_again_gives_the_same(self, tmp_path):
        graph = linked(
            tmp_path, {"views.view.lkml": ORDERS_VIEW, "sales.dashboard.lookml": DASHBOARD}
        )
        once = graph.stats()
        link_looker(graph, scan_looker(tmp_path, tmp_path, ["."]))
        assert graph.stats() == once


class TestAScanIsChecked:
    VIEW: dict[str, Any] = {
        "name": "v",
        "file": "v.view.lkml",
        "line": 1,
        "models": [],
        "table": {
            "reads": [
                {
                    "parts": [None, "analytics", "orders"],
                    "file": "v.view.lkml",
                    "line": 2,
                    "how": "sql_table_name",
                }
            ],
            "views": [],
            "unknown": False,
        },
        "fields": [],
    }

    def link(self, **scan: Any) -> MetadataGraph:
        graph = dbt_graph()
        link_looker(graph, {"views": [self.VIEW], **scan})
        return graph

    @pytest.mark.parametrize(
        "field",
        [
            {"name": 7, "kind": "dimension", "file": "f", "line": 1},
            {"name": "x", "kind": None, "file": "f", "line": 1},
            {"name": "x", "kind": "dimension", "file": None, "line": 1},
            {
                "name": "x",
                "kind": "dimension",
                "file": "f",
                "line": 1,
                "reads": {"fields": [[1, "a"], "b", [None, ""]]},
            },
        ],
    )
    def test_a_bad_field_reads_nothing(self, field):
        graph = dbt_graph()
        link_looker(graph, {"views": [self.VIEW | {"fields": [field]}]})
        assert all(not graph.out_edges(c.id) for c in graph.columns_of("looker:view.v"))

    @pytest.mark.parametrize(
        "table",
        [
            {"columns": {"x": [["bad", "x"], [[None, None, "orders"], 7], "y"]}},
            {"columns": "x"},
            {"ndt": {"x": [[1, 2]]}},
        ],
    )
    def test_bad_tables_read_nothing_of_their_columns(self, table):
        view = self.VIEW | {
            # A table that cannot all be known makes the view a node, so its fields are read
            "table": {"reads": [], "views": [], "unknown": True, **table},
            "fields": [
                {
                    "name": "f",
                    "kind": "dimension",
                    "file": "f",
                    "line": 1,
                    "reads": {"columns": ["x"]},
                }
            ],
        }
        graph = dbt_graph()
        link_looker(graph, {"views": [view]})
        assert not [
            e for e in graph.edges if e.upstream == "looker:view.v#f" and "#" in e.downstream
        ]

    @pytest.mark.parametrize(
        "explore",
        [
            {
                "model": 7,
                "name": "e",
                "file": "f",
                "line": 1,
                "views": [{"name": "v", "file": "f", "line": 1}],
            },
            {
                "model": "m",
                "name": "e",
                "file": "f",
                "line": 1,
                "views": [{"name": "v", "file": "f", "line": True}],
            },
        ],
    )
    def test_a_bad_explore_is_not_a_node(self, explore):
        graph = self.link(explores=[explore])
        assert not [n for n in graph.nodes.values() if n.subkind == "explore"]

    @pytest.mark.parametrize(
        "board",
        [
            {"name": 7, "file": "f", "line": 1, "reads": []},
            {
                "name": "d",
                "file": "f",
                "line": 1,
                "reads": [{"view": "v", "field": 7, "file": "f", "line": 1}],
            },
        ],
    )
    def test_a_bad_dashboard_reads_nothing(self, board):
        graph = self.link(dashboards=[board])
        assert not [n for n in graph.nodes.values() if n.subkind == "dashboard"]

    def test_a_declared_consumer_that_is_not_one(self):
        graph = self.link(
            annotations={"consumers": [{"id": "tableau:x", "consumes": []}, {"id": "looker:x"}]}
        )
        assert "tableau:x" not in graph.nodes and "looker:x" not in graph.nodes
