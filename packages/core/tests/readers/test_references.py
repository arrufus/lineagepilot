"""Table names to dbt nodes (``References``), as every reader matches them."""

from __future__ import annotations

from lineagepilot_core.graph.model import (
    Confidence,
    EdgeKind,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
)
from lineagepilot_core.readers.common.references import References, TableMatch

DECLARED = Evidence(Origin.MANIFEST, Confidence.DECLARED)


def graph(adapter: str | None = None) -> MetadataGraph:
    found = MetadataGraph(adapter_type=adapter)
    for node_id, relation, kind in (
        ("model.p.orders", "db.analytics.orders", NodeKind.MODEL),
        ("model.p.stg_orders", "db.staging.orders", NodeKind.MODEL),
        ("source.p.raw.events", "db.raw.events", NodeKind.SOURCE),
    ):
        found.add_node(Node(node_id, kind, node_id))
        found.add_node(Node(f"relation:{relation}", NodeKind.RELATION, relation))
        found.add_edge(EdgeKind.MATERIALISES, node_id, f"relation:{relation}", DECLARED)
    return found


class TestMatch:
    def test_a_full_name(self):
        assert References(graph()).match(["DB", "Analytics", "orders"]) == TableMatch(
            ["model.p.orders"]
        )

    def test_a_partial_name_one_relation_ends_with(self):
        assert References(graph()).match([None, "analytics", "orders"]) == TableMatch(
            ["model.p.orders"], partial=True
        )

    def test_one_several_end_with(self):
        assert References(graph()).match([None, None, "orders"]) == TableMatch(
            several=["relation:db.analytics.orders", "relation:db.staging.orders"]
        )

    def test_none_end_with(self):
        assert References(graph()).match([None, None, "nothing"]) == TableMatch()
        assert References(graph()).match([None, None, None]) == TableMatch()

    def test_table_says_the_same_without_the_relations(self):
        references = References(graph())
        assert references.table([None, None, "orders"]) == ([], False)
        assert references.table([None, "raw", "events"]) == (["source.p.raw.events"], True)

    def test_who_a_relation_belongs_to(self):
        assert References(graph()).builders("relation:db.raw.events") == ["source.p.raw.events"]

    def test_snowflake_folds_to_upper_case(self):
        found = MetadataGraph(adapter_type="snowflake")
        found.add_node(Node("model.p.o", NodeKind.MODEL, "o"))
        found.add_node(Node("relation:DB.S.O", NodeKind.RELATION, "o"))
        found.add_edge(EdgeKind.MATERIALISES, "model.p.o", "relation:DB.S.O", DECLARED)
        assert References(found).match(["db", "s", "o"]).nodes == ["model.p.o"]

    def test_a_quoted_name_keeps_its_case_on_snowflake(self):
        """As a case-sensitive naming convention of dlt's writes a name (task 11.4)."""
        found = MetadataGraph(adapter_type="snowflake")
        for node_id, relation in (("model.p.upper", "DB.S.O"), ("model.p.mixed", "DB.S.Orders")):
            found.add_node(Node(node_id, NodeKind.MODEL, node_id))
            found.add_node(Node(f"relation:{relation}", NodeKind.RELATION, relation))
            found.add_edge(EdgeKind.MATERIALISES, node_id, f"relation:{relation}", DECLARED)
        references = References(found)
        assert references.match([None, "S", "Orders"], quoted=True).nodes == ["model.p.mixed"]
        assert references.match([None, "s", "o"], quoted=True).nodes == []
        assert references.match([None, "s", "o"]).nodes == ["model.p.upper"]
