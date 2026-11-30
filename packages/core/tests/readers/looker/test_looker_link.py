"""Views in the graph (task 9.3): each view a consumer that reads the dbt nodes its table names."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from lineagepilot_core.analysis import impact
from lineagepilot_core.graph.model import (
    LOOKER,
    Confidence,
    EdgeKind,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
)
from lineagepilot_core.readers.looker.link import link_looker, unlink_looker
from lineagepilot_core.readers.looker.scan import scan_looker

DECLARED = Evidence(Origin.MANIFEST, Confidence.DECLARED)
# dbt's nodes and the relations they build: two of them end with "orders"
RELATIONS = {
    "model.shop.orders": "db.analytics.orders",
    "model.shop.stg_orders": "db.staging.orders",
    "model.shop.customers": "db.analytics.customers",
    "source.shop.raw.events": "db.raw.events",
}


def dbt_graph() -> MetadataGraph:
    graph = MetadataGraph()
    for node_id, relation in RELATIONS.items():
        kind = NodeKind.SOURCE if node_id.startswith("source.") else NodeKind.MODEL
        graph.add_node(Node(node_id, kind, node_id.rsplit(".", 1)[-1]))
        graph.add_node(Node(f"relation:{relation}", NodeKind.RELATION, relation))
        graph.add_edge(EdgeKind.MATERIALISES, node_id, f"relation:{relation}", DECLARED)
    graph.add_edge(EdgeKind.DEPENDS_ON, "model.shop.stg_orders", "model.shop.orders", DECLARED)
    return graph


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def linked(root: Path, files: dict[str, str], graph: MetadataGraph | None = None) -> MetadataGraph:
    for relative, text in files.items():
        write(root, relative, text)
    graph = graph or dbt_graph()
    link_looker(graph, scan_looker(root, root, ["."]))
    return graph


def view(name: str, body: str) -> str:
    return f"view: {name} {{\n{body}}}\n"


def reads(graph: MetadataGraph, node_id: str) -> dict[str, str]:
    return {
        e.downstream: e.confidence.value for e in graph.out_edges(node_id, (EdgeKind.CONSUMES,))
    }


def looker_nodes(graph: MetadataGraph) -> list[str]:
    return sorted(n.id for n in graph.nodes.values() if n.tool == LOOKER)


class TestMatching:
    @pytest.mark.parametrize(
        ("table", "read"),
        [
            ("db.analytics.orders", {"model.shop.orders": "inferred"}),
            ('"DB"."ANALYTICS"."ORDERS"', {"model.shop.orders": "inferred"}),
            ("analytics.orders", {"model.shop.orders": "heuristic"}),
            ("raw.events", {"source.shop.raw.events": "heuristic"}),
        ],
    )
    def test_a_table_name(self, tmp_path, table, read):
        graph = linked(tmp_path, {"v.view.lkml": view("v", f"  sql_table_name: {table} ;;\n")})
        assert reads(graph, "looker:view.v") == read
        assert graph.unresolved == []

    def test_a_view_with_no_table_reads_the_one_named_like_it(self, tmp_path):
        graph = linked(tmp_path, {"v.view.lkml": view("customers", "  dimension: id {}\n")})
        assert reads(graph, "looker:view.customers") == {"model.shop.customers": "heuristic"}

    def test_a_partial_name_several_relations_end_with(self, tmp_path):
        """An unknown, not a guess (D-m), listed when impact reaches any of them."""
        graph = linked(tmp_path, {"v.view.lkml": view("v", "  sql_table_name: orders ;;\n")})
        assert reads(graph, "looker:view.v") == {}
        [found] = graph.unresolved
        assert found.subject == "looker:view.v" and found.reference == "value not known"
        assert found.reason.startswith(
            "v.view.lkml:2: the table name 'orders' is the end of 2 relations' names, "
            "db.analytics.orders, db.staging.orders."
        )
        assert graph.unknown_scope[found] == frozenset(
            {
                "model.shop.orders",
                "model.shop.stg_orders",
                "relation:db.analytics.orders",
                "relation:db.staging.orders",
            }
        )
        assert impact(graph, ["model.shop.stg_orders"]).unknowns == [found]
        assert impact(graph, ["model.shop.customers"]).unknowns == []

    def test_so_many_that_some_are_left_unnamed(self, tmp_path):
        graph = dbt_graph()
        for i in range(7):
            relation = f"relation:db.s{i}.orders"
            graph.add_node(Node(relation, NodeKind.RELATION, relation))
        linked(tmp_path, {"v.view.lkml": view("v", "  sql_table_name: orders ;;\n")}, graph)
        [found] = graph.unresolved
        assert "is the end of 9 relations' names, " in found.reason
        assert ", and 4 more." in found.reason

    def test_a_name_no_relation_has_reads_nothing_and_is_counted(self, tmp_path):
        graph = linked(tmp_path, {"v.view.lkml": view("v", "  sql_table_name: other.thing ;;\n")})
        assert looker_nodes(graph) == [] and graph.unresolved == []
        summary = graph.readers[LOOKER]
        assert summary.consumers == 0 and summary.unlinked == 1


class TestViews:
    def test_a_node_with_its_place_and_models(self, tmp_path):
        files = {
            "models/shop.model.lkml": 'include: "/views/*.view"\nexplore: v {}\n',
            "views/v.view.lkml": "\n" + view("v", "  sql_table_name: analytics.orders ;;\n"),
        }
        graph = linked(tmp_path, files)
        node = graph.nodes["looker:view.v"]
        assert (node.kind, node.tool, node.subkind, node.name) == (
            NodeKind.CONSUMER,
            LOOKER,
            "view",
            "v",
        )
        assert node.file_path == "views/v.view.lkml"
        assert node.properties == {"models": ["shop"], "line": 1, "col": 0}
        [edge] = graph.out_edges(node.id, (EdgeKind.CONSUMES,))
        [evidence] = edge.evidence
        assert evidence.origin is Origin.LOOKML and evidence.location.start_line == 2
        assert evidence.artifact.path == "views/v.view.lkml" and evidence.artifact.sha256

    def test_a_view_in_no_model_is_a_node(self, tmp_path):
        """The owner's decision, 28 November 2026: a project of views alone still shows what reads
        dbt."""
        graph = linked(
            tmp_path, {"v.view.lkml": view("v", "  sql_table_name: analytics.orders ;;\n")}
        )
        assert graph.nodes["looker:view.v"].properties["models"] == []

    def test_one_node_reads_what_each_model_sees(self, tmp_path):
        files = {
            "a.model.lkml": 'include: "v.view"\ninclude: "a.lkml"\nexplore: v {}\n',
            "b.model.lkml": 'include: "v.view"\nexplore: v {}\n',
            "a.lkml": "view: +v {\n  sql_table_name: analytics.customers ;;\n}\n",
            "v.view.lkml": view("v", "  sql_table_name: analytics.orders ;;\n"),
        }
        graph = linked(tmp_path, files)
        assert looker_nodes(graph) == [
            "looker:explore.a.v",
            "looker:explore.b.v",
            "looker:view.v",
        ]
        assert reads(graph, "looker:view.v") == {
            "model.shop.orders": "heuristic",
            "model.shop.customers": "heuristic",
        }
        assert graph.nodes["looker:view.v"].properties["models"] == ["a", "b"]

    def test_a_view_that_must_be_extended_is_not_a_node(self, tmp_path):
        text = view(
            "base", "  extension: required\n  sql_table_name: analytics.orders ;;\n"
        ) + view("child", "  extends: [base]\n")
        graph = linked(tmp_path, {"v.view.lkml": text})
        assert looker_nodes(graph) == ["looker:view.child"]
        assert reads(graph, "looker:view.child") == {"model.shop.orders": "heuristic"}

    def test_paths_are_relative_to_the_dbt_project(self, tmp_path):
        write(tmp_path, "dbt/dbt_project.yml", "name: shop\n")
        write(tmp_path, "looker/v.view.lkml", view("v", "  sql_table_name: analytics.orders ;;\n"))
        graph = dbt_graph()
        link_looker(graph, scan_looker(tmp_path / "dbt", tmp_path, ["."]))
        node = graph.nodes["looker:view.v"]
        assert node.file_path == "../looker/v.view.lkml"
        [edge] = graph.out_edges(node.id)
        assert edge.evidence[0].location.path == "../looker/v.view.lkml"


class TestViewsReadingViews:
    def test_through_sql_table_name(self, tmp_path):
        files = {
            "a.view.lkml": view("a", "  sql_table_name: analytics.orders ;;\n"),
            "b.view.lkml": view(
                "b", "  derived_table: { sql: SELECT * FROM ${a.SQL_TABLE_NAME} ;; }\n"
            ),
            "c.view.lkml": view("c", "  sql_table_name: ${b.SQL_TABLE_NAME} ;;\n"),
        }
        graph = linked(tmp_path, files)
        assert reads(graph, "looker:view.b") == {"looker:view.a": "inferred"}
        assert reads(graph, "looker:view.c") == {"looker:view.b": "inferred"}
        found = impact(graph, ["model.shop.orders"])
        assert {"looker:view.a", "looker:view.b", "looker:view.c"} <= set(found.nodes)

    def test_a_view_of_a_view_outside_dbt_is_not_a_node(self, tmp_path):
        files = {
            "a.view.lkml": view("a", "  sql_table_name: other.thing ;;\n"),
            "b.view.lkml": view("b", "  sql_table_name: ${a.SQL_TABLE_NAME} ;;\n"),
            "c.view.lkml": view("c", "  sql_table_name: ${c.SQL_TABLE_NAME} ;;\n"),
        }
        graph = linked(tmp_path, files)
        assert looker_nodes(graph) == [] and graph.readers[LOOKER].unlinked == 3

    def test_a_view_that_reads_dbt_and_a_view_outside_it(self, tmp_path):
        files = {
            "a.view.lkml": view("a", "  sql_table_name: other.thing ;;\n"),
            "b.view.lkml": view(
                "b",
                "  derived_table: { sql: SELECT * FROM ${a.SQL_TABLE_NAME}, analytics.orders ;; "
                "}\n",
            ),
        }
        graph = linked(tmp_path, files)
        assert looker_nodes(graph) == ["looker:view.b"]
        assert reads(graph, "looker:view.b") == {"model.shop.orders": "heuristic"}

    def test_views_that_read_each_other(self, tmp_path):
        files = {
            "a.view.lkml": view(
                "a",
                "  derived_table: { sql: SELECT * FROM ${b.SQL_TABLE_NAME}, analytics.orders ;; "
                "}\n",
            ),
            "b.view.lkml": view("b", "  sql_table_name: ${a.SQL_TABLE_NAME} ;;\n"),
        }
        graph = linked(tmp_path, files)
        assert reads(graph, "looker:view.a") == {
            "looker:view.b": "inferred",
            "model.shop.orders": "heuristic",
        }
        assert reads(graph, "looker:view.b") == {"looker:view.a": "inferred"}

    def test_a_native_derived_table(self, tmp_path):
        files = {
            "shop.model.lkml": (
                'include: "*.view"\nexplore: orders {\n  join: buyer { from: customers }\n}\n'
            ),
            "views.view.lkml": view("orders", "  sql_table_name: analytics.orders ;;\n")
            + view("customers", "  sql_table_name: analytics.customers ;;\n"),
            "facts.view.lkml": view(
                "facts",
                "  derived_table: {\n    explore_source: orders {\n"
                "      column: id {}\n      column: name { field: buyer.name }\n    }\n  }\n",
            ),
        }
        graph = linked(tmp_path, files)
        assert reads(graph, "looker:view.facts") == {
            "looker:view.orders": "inferred",
            "looker:view.customers": "inferred",
        }


class TestWhereUnknownsAreListed:
    """The owner's decision, 28 November 2026: an unknown about a view whose table cannot be known,
    or about a whole file, is in every review."""

    def test_a_view_whose_table_cannot_be_known(self, tmp_path):
        text = view("v", "  derived_table: { sql: SELECT * FROM {% parameter t %} ;; }\n")
        graph = linked(tmp_path, {"v.view.lkml": text})
        assert looker_nodes(graph) == ["looker:view.v"] and reads(graph, "looker:view.v") == {}
        [found] = graph.unresolved
        assert found.reference == "Liquid" and graph.unknown_scope[found] is None
        assert impact(graph, ["model.shop.customers"]).unknowns == [found]

    def test_a_whole_file(self, tmp_path):
        graph = linked(tmp_path, {"broken.view.lkml": "view: a {\n}\n}\n"})
        [found] = graph.unresolved
        assert found.subject == "looker:broken.view.lkml" and graph.unknown_scope[found] is None
        assert impact(graph, ["model.shop.customers"]).unknowns == [found]

    def test_an_include_that_is_not_followed(self, tmp_path):
        files = {"shop.model.lkml": 'include: "/views/gone.view"\n'}
        graph = linked(tmp_path, files)
        [found] = graph.unresolved
        assert graph.unknown_scope[found] is None

    def test_liquid_before_a_name_several_relations_end_with(self, tmp_path):
        """Listed when impact reaches any of those relations, as the partial name is."""
        text = view("v", "  sql_table_name: {{ _user_attributes['schema'] }}.orders ;;\n")
        graph = linked(tmp_path, {"v.view.lkml": text})
        assert looker_nodes(graph) == ["looker:view.v"]
        assert sorted(u.reference for u in graph.unresolved) == ["Liquid", "value not known"]
        for found in graph.unresolved:
            assert "model.shop.orders" in graph.unknown_scope[found]
        assert len(impact(graph, ["model.shop.orders"]).unknowns) == 2
        assert impact(graph, ["model.shop.customers"]).unknowns == []

    def test_liquid_before_a_name_one_relation_ends_with(self, tmp_path):
        """The view is linked, and its unknown listed with it."""
        text = view("v", "  sql_table_name: {{ _user_attributes['schema'] }}.customers ;;\n")
        graph = linked(tmp_path, {"v.view.lkml": text})
        assert reads(graph, "looker:view.v") == {"model.shop.customers": "heuristic"}
        [found] = graph.unresolved
        assert found not in graph.unknown_scope
        assert impact(graph, ["model.shop.customers"]).unknowns == [found]
        assert impact(graph, ["model.shop.orders"]).unknowns == []

    def test_one_about_a_field_of_a_linked_view(self, tmp_path):
        text = view(
            "v",
            "  sql_table_name: analytics.customers ;;\n"
            "  dimension: d { sql: {% if x %}1{% endif %} ;; }\n",
        )
        graph = linked(tmp_path, {"v.view.lkml": text})
        [found] = graph.unresolved
        assert found.subject == "looker:view.v#d" and found not in graph.unknown_scope
        assert impact(graph, ["model.shop.orders"]).unknowns == []

    def test_one_about_a_view_outside_dbt(self, tmp_path):
        text = view("v", "  sql_table_name: {{ _user_attributes['schema'] }}.thing ;;\n")
        graph = linked(tmp_path, {"v.view.lkml": text})
        [found] = graph.unresolved
        assert looker_nodes(graph) == [] and found not in graph.unknown_scope

    def test_an_acknowledged_partial_name_is_answered(self, tmp_path):
        write(
            tmp_path,
            ".lineagepilot/lineage.yml",
            "version: 1\nacknowledged:\n  - {file: v.view.lkml, line: 2, reason: known}\n",
        )
        graph = linked(tmp_path, {"v.view.lkml": view("v", "  sql_table_name: orders ;;\n")})
        assert graph.unresolved == [] and graph.unknown_scope == {}

    def test_one_partial_name_seen_by_two_models_is_one_unknown(self, tmp_path):
        files = {
            "a.model.lkml": 'include: "v.view"\ninclude: "a.lkml"\n',
            "b.model.lkml": 'include: "v.view"\n',
            "a.lkml": "view: +v {\n  dimension: extra {}\n}\n",
            "v.view.lkml": view("v", "  sql_table_name: orders ;;\n"),
        }
        graph = linked(tmp_path, files)
        assert [u.reference for u in graph.unresolved] == ["value not known"]


class TestLinkAndUnlink:
    FILES = {
        "v.view.lkml": view("v", "  sql_table_name: analytics.orders ;;\n")
        + view("w", "  derived_table: { sql: SELECT {{ x }} ;; }\n")
        + view("x", "  sql_table_name: other.thing ;;\n"),
    }

    def test_the_summary_counts_what_it_linked(self, tmp_path):
        graph = linked(tmp_path, self.FILES)
        summary = graph.readers[LOOKER]
        assert (summary.consumers, summary.links, summary.unknowns, summary.unlinked) == (
            2,
            1,
            1,
            1,
        )

    def test_unlinking_leaves_the_dbt_graph_as_it_was(self, tmp_path):
        before = dbt_graph().stats()
        graph = linked(tmp_path, self.FILES)
        assert graph.unknown_scope
        unlink_looker(graph)
        assert graph.stats() == before and graph.unknown_scope == {}

    def test_another_readers_scopes_stay(self, tmp_path):
        graph = linked(tmp_path, self.FILES)
        other = next(iter(graph.unknown_scope))
        kept = type(other)("x", "y", "z", Evidence(Origin.DAG_STATIC, Confidence.HEURISTIC))
        graph.unknown_scope[kept] = None
        link_looker(graph, scan_looker(tmp_path, tmp_path, ["."]))
        assert kept in graph.unknown_scope and len(graph.unknown_scope) == 2

    def test_reading_again_replaces_it(self, tmp_path):
        graph = linked(tmp_path, self.FILES)
        once = (graph.stats(), len(graph.unknown_scope))
        link_looker(graph, scan_looker(tmp_path, tmp_path, ["."]))
        assert (graph.stats(), len(graph.unknown_scope)) == once


class TestAScanIsChecked:
    """The child process's JSON is checked before it is used."""

    GOOD: dict[str, Any] = {
        "name": "v",
        "file": "v.view.lkml",
        "line": 1,
        "models": [],
        "table": {
            "reads": [{"parts": [None, "analytics", "orders"], "file": "v.view.lkml", "line": 2}],
            "views": [],
            "unknown": False,
        },
    }

    def link(self, *views: Any) -> MetadataGraph:
        graph = dbt_graph()
        link_looker(graph, {"views": list(views)})
        return graph

    def test_a_good_one(self):
        assert looker_nodes(self.link(self.GOOD)) == ["looker:view.v"]

    @pytest.mark.parametrize(
        "bad",
        [
            {"name": 7},
            {"name": ""},
            {"name": "x" * 1001},
            {"file": None},
            {"line": True},
            {"table": "x"},
            {"table": {"reads": [{"parts": ["a", "b"], "file": "f", "line": 1}]}},
            {"table": {"reads": [{"parts": [None, None, None], "file": "f", "line": 1}]}},
            {"table": {"reads": [{"parts": [None, 7, "t"], "file": "f", "line": 1}]}},
            {"table": {"reads": [{"parts": [None, None, "t"], "file": "", "line": 1}]}},
            {"table": {"reads": "x", "views": [{"name": 7, "file": "f", "line": 1}]}},
            {"extension_required": True},
        ],
    )
    def test_a_bad_one_reads_nothing(self, bad):
        assert looker_nodes(self.link(self.GOOD | bad)) == []

    def test_a_view_that_reads_itself(self):
        table = {"reads": [], "views": [{"name": "v", "file": "f", "line": 1}], "unknown": False}
        assert looker_nodes(self.link(self.GOOD | {"table": table})) == []

    def test_an_unknown_about_a_view_that_is_not_one(self):
        graph = dbt_graph()
        record = {
            "category": "liquid",
            "reason": "r",
            "file": "f",
            "line": 1,
            "subject": "looker:explore.m.e",
        }
        link_looker(graph, {"views": [self.GOOD], "unknowns": [record]})
        [found] = graph.unresolved
        assert found not in graph.unknown_scope
