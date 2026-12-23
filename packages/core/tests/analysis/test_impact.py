"""The impact query: column-precise where lineage is known, model level where it is not."""

from __future__ import annotations

import pytest
from support import project_config

from lineagepilot_core.analysis import Granularity, impact
from lineagepilot_core.graph import (
    Column,
    Confidence,
    EdgeKind,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    Unresolved,
    build_dbt_graph,
)
from lineagepilot_core.graph.column_lineage import add_column_lineage, compiled_sql
from lineagepilot_core.graph.model import ColumnLineageStatus, LineageState
from lineagepilot_core.parsers import DbtParser
from lineagepilot_core.readers.registry import PIPELINE_READERS, READERS

DECLARED = Evidence(Origin.MANIFEST, Confidence.DECLARED)
INFERRED = Evidence(Origin.COMPILED_SQL, Confidence.INFERRED)
GUESSED = Evidence(Origin.DAG_STATIC, Confidence.HEURISTIC)
RAN = Evidence(Origin.DAG_STATIC, Confidence.OBSERVED)  # as a record of a run would say
RESOLVED = ColumnLineageStatus(LineageState.RESOLVED)
PILOT = "model.pilot_shop"


@pytest.fixture
def graph() -> MetadataGraph:
    """a -> b -> c, a -> d, b -> exposure, a task runs c; columns a#x, a#y, b#x, c#x, d#z."""
    g = MetadataGraph()
    for node_id, kind in (
        ("a", NodeKind.MODEL),
        ("b", NodeKind.MODEL),
        ("c", NodeKind.MODEL),
        ("d", NodeKind.MODEL),
        ("e", NodeKind.EXPOSURE),
        ("airflow:dag.t", NodeKind.TASK),
    ):
        tool = "airflow" if kind is NodeKind.TASK else None
        g.add_node(Node(node_id, kind, node_id, tool=tool))
    for up, down in (("a", "b"), ("b", "c"), ("a", "d"), ("b", "e")):
        g.add_edge(EdgeKind.DEPENDS_ON, up, down, DECLARED)
    g.add_edge(EdgeKind.ORCHESTRATES, "airflow:dag.t", "c", GUESSED)
    for column in ("a#x", "a#y", "b#x", "c#x", "d#z"):
        node_id, name = column.split("#")
        g.add_column(Column(column, node_id, name))
    g.add_edge(EdgeKind.DERIVES, "a#x", "b#x", INFERRED, transformation="passthrough")
    g.add_edge(EdgeKind.DERIVES, "b#x", "c#x", INFERRED, transformation="aggregate")
    g.add_edge(EdgeKind.DERIVES, "a#y", "d#z", INFERRED)
    return g


def summary(result):
    return {
        n.id: (n.depth, n.granularity.value, n.confidence.value, n.columns, n.reason)
        for n in result.nodes.values()
    }


def test_node_targets_are_model_level_and_declared(graph):
    result = impact(graph, ["a"])
    assert summary(result) == {
        "b": (1, "model", "declared", [], None),
        "d": (1, "model", "declared", [], None),
        "c": (2, "model", "declared", [], None),
        "e": (2, "model", "declared", [], None),
        "airflow:dag.t": (3, "model", "heuristic", [], None),
    }
    assert result.counts() == {"exposure": 1, "model": 3, "task": 1}
    # By tool, which CodeLens words come from (task 7.6)
    assert result.counts_by_tool() == {
        ("exposure", None): 1,
        ("model", None): 3,
        ("task", "airflow"): 1,
    }
    # Less what is counted as something else: an exposure, as the dashboard it names (LP-4fe)
    assert result.counts_by_tool(skip={"e"}) == {("model", None): 3, ("task", "airflow"): 1}


def test_column_targets_follow_derives_where_lineage_is_known(graph):
    for node_id in ("b", "c", "d"):
        graph.column_lineage[node_id] = RESOLVED
    result = impact(graph, ["a#x"])
    assert summary(result) == {
        "b": (1, "column", "inferred", ["b#x"], None),
        "c": (2, "column", "inferred", ["c#x"], None),
        "e": (2, "model", "inferred", [], "uses the whole node"),
        "airflow:dag.t": (3, "model", "heuristic", [], "uses the whole node"),
    }
    # d does not use a#x, and its lineage is known, so it is not impacted
    assert "d" not in impact(graph, ["a#x"]).nodes
    assert summary(impact(graph, ["a#y"])) == {"d": (1, "column", "inferred", ["d#z"], None)}


def test_unknown_or_missing_lineage_falls_back_to_model_level(graph):
    graph.column_lineage["b"] = RESOLVED
    graph.column_lineage["d"] = ColumnLineageStatus(LineageState.UNKNOWN, "no catalog.json")
    # c has no status: not computed yet
    result = impact(graph, ["a#x"])
    assert summary(result)["d"] == (
        1,
        "model",
        "inferred",
        [],
        "column lineage unknown: no catalog.json",
    )
    # c is reached through b#x, and also at model level, because its lineage was never
    # computed: the model-level fallback wins, and the column it reached is still listed
    assert summary(result)["c"] == (2, "model", "inferred", ["c#x"], "column lineage not computed")


def test_a_partial_status_still_counts_as_known(graph):
    for node_id in ("b", "c", "d"):
        graph.column_lineage[node_id] = ColumnLineageStatus(
            LineageState.PARTIAL, "1 did not resolve"
        )
    assert "d" not in impact(graph, ["a#x"]).nodes


def test_column_lineage_callback_can_compute_on_demand(graph):
    asked = []

    def status(node_id: str):
        asked.append(node_id)
        return RESOLVED

    impact(graph, ["a#x"], column_lineage=status)
    assert sorted(set(asked)) == ["b", "c", "d"]


def test_confidence_takes_the_strongest_path(graph):
    graph.add_node(Node("f", NodeKind.MODEL, "f"))
    graph.add_edge(EdgeKind.DEPENDS_ON, "airflow:dag.t", "f", GUESSED)  # a weak path
    graph.add_edge(EdgeKind.DEPENDS_ON, "a", "f", DECLARED)  # and a strong one
    assert impact(graph, ["a"]).nodes["f"].confidence is Confidence.DECLARED


def test_a_path_is_as_sure_as_its_weakest_step_with_what_a_run_shows_in_the_order(graph):
    """Below declared and above inferred (D-11, LP-sn4): no traversal treats it as declared."""
    for node_id in ("f", "g", "h"):
        graph.add_node(Node(node_id, NodeKind.MODEL, node_id))
    graph.add_edge(EdgeKind.DEPENDS_ON, "a", "f", RAN)
    graph.add_edge(EdgeKind.DEPENDS_ON, "f", "g", DECLARED)
    graph.add_edge(EdgeKind.DEPENDS_ON, "g", "h", GUESSED)
    graph.add_edge(EdgeKind.DEPENDS_ON, "d", "h", INFERRED)  # a, d, h: inferred
    nodes = impact(graph, ["a"]).nodes
    assert nodes["f"].confidence is nodes["g"].confidence is Confidence.OBSERVED
    assert nodes["h"].confidence is Confidence.INFERRED  # stronger than through f and g


def test_a_stronger_path_found_later_still_wins_and_is_passed_on(graph):
    """The first path to reach x is weak and short; the strong one is longer, so x has its
    confidence before c, which the strong path comes through, has its own. What x reaches, and
    a cycle among tasks after it, take the stronger confidence too."""
    for node_id in ("x", "y"):
        graph.add_node(Node(node_id, NodeKind.MODEL, node_id))
    graph.add_edge(EdgeKind.DEPENDS_ON, "a", "x", GUESSED)  # depth 1, weak
    graph.add_edge(EdgeKind.DEPENDS_ON, "c", "x", DECLARED)  # a, b, c, x: depth 3, strong
    graph.add_edge(EdgeKind.DEPENDS_ON, "x", "y", DECLARED)
    for task in ("airflow:dag.u", "airflow:dag.v"):
        graph.add_node(Node(task, NodeKind.TASK, task, tool="airflow"))
    graph.add_edge(EdgeKind.ORCHESTRATES, "airflow:dag.u", "y", DECLARED)
    graph.add_edge(EdgeKind.TASK_DEPENDS_ON, "airflow:dag.u", "airflow:dag.v", DECLARED)
    graph.add_edge(EdgeKind.TASK_DEPENDS_ON, "airflow:dag.v", "airflow:dag.u", DECLARED)
    nodes = impact(graph, ["a"]).nodes
    assert nodes["x"].depth == 1
    confidences = {n: nodes[n].confidence for n in ("x", "y", "airflow:dag.u", "airflow:dag.v")}
    assert set(confidences.values()) == {Confidence.DECLARED}
    assert nodes["airflow:dag.t"].confidence is Confidence.HEURISTIC  # its own edge is a guess


def test_max_depth(graph):
    result = impact(graph, ["a"], max_depth=1)
    assert set(result.nodes) == {"b", "d"} and result.truncated
    assert not impact(graph, ["a"], max_depth=3).truncated


def test_unknowns_cover_targets_impacted_nodes_and_their_columns(graph):
    for subject in ("a", "b#x", "d", "zzz"):
        graph.add_unresolved(Unresolved(subject, "ref", "reason", INFERRED))
    graph.add_column(Column("b#other", "b", "other"))
    graph.add_unresolved(Unresolved("b#other", "ref", "reason", INFERRED))
    result = impact(graph, ["a"])
    assert [u.subject for u in result.unknowns] == ["a", "b#other", "b#x", "d"]


@pytest.mark.parametrize("tool", sorted(READERS))
def test_a_reader_of_pipelines_unknowns_are_listed_wherever_they_are(graph, tool):
    """A task or job whose selection cannot be read may run any node, so every unknown from a
    reader of pipelines is listed, as the registry says which they are (LP-pd4); another reader's
    only where the impact reaches its subject."""
    origins = READERS[tool].origins
    assert origins
    for origin in origins:
        found = Unresolved(
            f"{tool}:far.away", origin.value, "reason", Evidence(origin, GUESSED.confidence)
        )
        graph.add_unresolved(found)
    listed = {u.evidence.origin for u in impact(graph, ["a"]).unknowns}
    assert listed == (origins if tool in PIPELINE_READERS else set())


def test_without_its_unknowns_an_impact_reaches_the_same(graph):
    """A CodeLens counts what an impact reaches, for each node of a file: listing every unknown
    from a reader of pipelines for each was most of its time (LP-y3w)."""
    dagster = Evidence(Origin.DAGSTER_DEFS, GUESSED.confidence)
    for k in range(3):
        graph.add_unresolved(Unresolved(f"dagster:job.{k}", "select", "too long", dagster))
    graph.add_unresolved(Unresolved("b", "ref", "reason", INFERRED))
    whole, bare = impact(graph, ["a#x"]), impact(graph, ["a#x"], unknowns=False)
    assert len(whole.unknowns) == 4 and bare.unknowns == []
    assert bare.nodes == whole.nodes and bare.counts_by_tool() == whole.counts_by_tool()
    assert (bare.targets, bare.truncated) == (whole.targets, whole.truncated)


def test_a_reader_can_widen_where_an_unknown_is_listed(graph):
    """``graph.unknown_scope`` (task 9.3): None is every impact; a set, any impact that reaches
    one of its nodes; an unknown not in it, only an impact that reaches its subject."""
    looked = Evidence(Origin.LOOKML, Confidence.HEURISTIC)
    everywhere = Unresolved("looker:view.v", "liquid", "anything", looked)
    either = Unresolved("looker:view.w", "value not known", "c or d", looked)
    neither = Unresolved("looker:view.x", "liquid", "only x", looked)
    for record in (everywhere, either, neither):
        graph.add_unresolved(record)
    graph.unknown_scope[everywhere] = None
    graph.unknown_scope[either] = frozenset({"c", "d"})
    assert [u.reason for u in impact(graph, ["e"]).unknowns] == ["anything"]
    assert [u.reason for u in impact(graph, ["c"]).unknowns] == ["anything", "c or d"]
    assert [u.reason for u in impact(graph, ["a"]).unknowns] == ["anything", "c or d"]


def test_a_column_that_reads_a_node_whole(graph):
    """A Looker field whose SQL cannot be read (task 9.4): any column of the node reaches it, and
    the consumer's other columns are not reached."""
    graph.add_node(Node("looker:view.v", NodeKind.CONSUMER, "v", tool="looker"))
    graph.consumer_lineage["looker:view.v"] = RESOLVED
    for name in ("known", "whole"):
        graph.add_column(Column(f"looker:view.v#{name}", "looker:view.v", name))
    graph.add_edge(EdgeKind.CONSUMES, "looker:view.v", "a", INFERRED)
    graph.add_edge(EdgeKind.CONSUMES, "looker:view.v#known", "a#x", INFERRED)
    graph.add_edge(EdgeKind.CONSUMES, "looker:view.v#whole", "a", GUESSED)
    found = impact(graph, ["a#y"])
    view = found.nodes["looker:view.v"]
    assert view.columns == ["looker:view.v#whole"] and view.confidence is Confidence.HEURISTIC
    found = impact(graph, ["a#x"])
    assert found.nodes["looker:view.v"].columns == ["looker:view.v#known", "looker:view.v#whole"]


def test_unknown_target(graph):
    with pytest.raises(KeyError, match="unknown node or column: nope"):
        impact(graph, ["nope"])


def test_other_columns_of_a_changed_node_are_not_impacted(graph):
    graph.add_edge(EdgeKind.DERIVES, "a#x", "a#y", INFERRED)  # not produced by real lineage
    graph.column_lineage.update(b=RESOLVED, c=RESOLVED, d=RESOLVED)
    result = impact(graph, ["a#x"])
    assert "a" not in result.nodes
    assert "d" in result.nodes  # reached through a#y, which a#x feeds


def test_sources_reading_a_changed_table(graph):
    graph.add_node(Node("relation:db.s.a", NodeKind.RELATION, "a"))
    graph.nodes["a"].relation_id = "relation:db.s.a"
    graph.add_node(Node("source.p.s.a", NodeKind.SOURCE, "a", relation_id="relation:db.s.a"))
    for node_id in ("a", "source.p.s.a"):
        graph.add_edge(EdgeKind.MATERIALISES, node_id, "relation:db.s.a", DECLARED)
    graph.add_column(Column("source.p.s.a#x", "source.p.s.a", "x"))
    graph.column_lineage.update(b=RESOLVED, c=RESOLVED, d=RESOLVED)
    assert impact(graph, ["a#x"]).nodes["source.p.s.a"].columns == ["source.p.s.a#x"]
    fallback = impact(graph, ["a#y"]).nodes["source.p.s.a"]
    assert (fallback.granularity, fallback.reason) == (
        Granularity.MODEL,
        "the source does not list this column",
    )


@pytest.fixture(scope="module")
def pilot():
    result = DbtParser().parse(project_config("pilot-1.12"))
    graph = build_dbt_graph(result)
    add_column_lineage(graph, compiled_sql(result))
    return graph


def test_pilot_column_impact_is_precise(pilot):
    """order_items does not use order_total, so it is not impacted (checked by hand). In the
    semantic layer, the order_total and lifetime_spend measures read the two columns, and revenue
    reads order_total. orders_placed and customers_served count other columns: not impacted."""
    result = impact(pilot, [f"{PILOT}.stg_orders#order_total"])
    semantic = "semantic_model.pilot_shop"
    assert {n.id: (n.columns, n.reads) for n in result.nodes.values()} == {
        f"{PILOT}.orders": ([f"{PILOT}.orders#order_total"], []),
        f"{PILOT}.customers": ([f"{PILOT}.customers#lifetime_spend"], []),
        f"{semantic}.orders": ([f"{semantic}.orders#order_total"], []),
        f"{semantic}.customers": ([f"{semantic}.customers#lifetime_spend"], []),
        "metric.pilot_shop.revenue": ([], [f"{semantic}.orders#order_total"]),
        # These use the whole of revenue
        "metric.pilot_shop.spend_per_customer": ([], []),
        "saved_query.pilot_shop.revenue_by_customer_type": ([], []),
    }
    by_column = [n.id for n in result.nodes.values() if n.granularity is Granularity.COLUMN]
    assert "metric.pilot_shop.revenue" in by_column
    spend = result.nodes["metric.pilot_shop.spend_per_customer"]
    assert (spend.granularity, spend.reason) == (Granularity.MODEL, "uses the whole node")
    assert result.unknowns == []


def test_pilot_lineage_computed_on_demand_is_followed(pilot):
    """The language server computes models on demand while the indexer is still busy:
    the derives edges a callback adds must be followed in the same query."""
    result = DbtParser().parse(project_config("pilot-1.12"))
    graph = build_dbt_graph(result)
    sql = compiled_sql(result)

    def on_demand(node_id: str):
        if node_id not in graph.column_lineage:
            add_column_lineage(graph, sql, [node_id])
        return graph.column_lineage[node_id]

    target = f"{PILOT}.stg_orders#order_total"
    found = impact(graph, [target], column_lineage=on_demand)
    expected = impact(pilot, [target])
    assert {n.id: (n.columns, n.granularity) for n in found.nodes.values()} == {
        n.id: (n.columns, n.granularity) for n in expected.nodes.values()
    }


def test_pilot_model_impact(pilot):
    result = impact(pilot, [f"{PILOT}.stg_orders"])
    models = {f"{PILOT}.orders", f"{PILOT}.order_items", f"{PILOT}.customers"}
    assert {n for n in result.nodes if n.startswith("model.")} == models
    # At model level everything the two marts' semantic models feed: not the locations one
    assert {n for n in result.nodes if not n.startswith("model.")} == {
        "semantic_model.pilot_shop.orders",
        "semantic_model.pilot_shop.customers",
        "metric.pilot_shop.revenue",
        "metric.pilot_shop.orders_placed",
        "metric.pilot_shop.customers_served",
        "metric.pilot_shop.spend_per_customer",
        "saved_query.pilot_shop.revenue_by_customer_type",
    }
    assert {n.confidence for n in result.nodes.values()} == {Confidence.DECLARED}


def test_pilot_seed_change_reaches_marts_through_the_source(pilot):
    result = impact(pilot, ["seed.pilot_shop.raw_orders"])
    assert result.nodes["source.pilot_shop.ecom.raw_orders"].depth == 1
    assert f"{PILOT}.customers" in result.nodes
