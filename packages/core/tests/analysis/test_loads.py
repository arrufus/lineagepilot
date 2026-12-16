"""``loads`` is followed along data flow only (LP-5d3, the final phases' U1).

A task that runs a model, or runs after a task that does, writes nothing that model made: no data
flows along control flow (``orchestrates``, ``task_depends_on``). So a path that has taken a step of
control flow takes no ``loads`` step after it, downstream, and a path that has come through what a
task loads takes no step of control flow after it, upstream. A changed task, or one that reads
what changed, loads what it loads.

U1's scratch case, of 3 December 2026: model x is run by task run_x, run_x precedes task load, and
load loads raw.orders, below which are stg_orders and fct. A change to x marked all three impacted.
"""

from __future__ import annotations

import pytest
from support import copy_impact_shop

from lineagepilot_core.analysis import Direction, impact, traverse
from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import (
    Column,
    Confidence,
    EdgeKind,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project

DOWN, UP = Direction.DOWNSTREAM, Direction.UPSTREAM
DECLARED = Evidence(Origin.MANIFEST, Confidence.DECLARED)
NOTED = Evidence(Origin.ANNOTATION, Confidence.DECLARED)

X, Y = "model.shop.x", "model.shop.y"
RAW = "source.shop.raw.orders"
TABLE = "relation:db.raw.orders"
STG, FCT = "model.shop.stg_orders", "model.shop.fct"
RUN_X, LOAD = "airflow:d.run_x", "airflow:d.load"
SYNC = "dagster:shop.sync"  # a task that reads y and writes raw.orders
BELOW = {RAW, STG, FCT}


def u1(through_table: bool = False) -> MetadataGraph:
    """x <-orchestrates- run_x -task_depends_on-> load -loads-> raw.orders -> stg_orders -> fct"""
    graph = MetadataGraph()
    for node_id in (X, Y, STG, FCT):
        graph.add_node(Node(node_id, NodeKind.MODEL, node_id.rsplit(".", 1)[1]))
    graph.add_node(Node(TABLE, NodeKind.RELATION, "orders"))
    graph.add_node(Node(RAW, NodeKind.SOURCE, "orders", relation_id=TABLE))
    graph.add_edge(EdgeKind.MATERIALISES, RAW, TABLE, DECLARED)
    graph.add_column(Column(f"{X}#id", X, "id"))
    for task in (RUN_X, LOAD):
        graph.add_node(Node(task, NodeKind.TASK, task.rsplit(".", 1)[1], tool="airflow"))
    graph.add_edge(EdgeKind.DEPENDS_ON, RAW, STG, DECLARED)
    graph.add_edge(EdgeKind.DEPENDS_ON, STG, FCT, DECLARED)
    graph.add_edge(EdgeKind.ORCHESTRATES, RUN_X, X, NOTED)
    graph.add_edge(EdgeKind.TASK_DEPENDS_ON, RUN_X, LOAD, NOTED)
    graph.add_edge(EdgeKind.LOADS, LOAD, TABLE if through_table else RAW, NOTED)
    return graph


def with_sync(graph: MetadataGraph) -> MetadataGraph:
    """And a task that reads y and writes raw.orders: data flows from y into the source."""
    graph.add_node(Node(SYNC, NodeKind.TASK, "sync", tool="dagster", subkind="asset"))
    graph.add_edge(EdgeKind.CONSUMES, SYNC, Y, NOTED)
    graph.add_edge(EdgeKind.LOADS, SYNC, RAW, NOTED)
    return graph


def reached(graph: MetadataGraph, starts: list[str], direction: Direction) -> set[str]:
    return set(traverse(graph, starts, direction).found())


class TestDownstream:
    @pytest.mark.parametrize("through_table", [False, True])
    def test_a_changed_model_stops_at_the_tasks_that_run_it_and_after_it(self, through_table):
        assert reached(u1(through_table), [X], DOWN) == {RUN_X, LOAD}

    @pytest.mark.parametrize("through_table", [False, True])
    def test_a_changed_loader_reaches_what_it_loads_and_below(self, through_table):
        found = traverse(u1(through_table), [LOAD], DOWN)
        assert set(found.found()) == BELOW
        assert [found.reached[ref].depth for ref in (RAW, STG, FCT)] == [1, 2, 3]

    def test_a_task_after_a_changed_task_loads_nothing_for_it(self):
        assert reached(u1(), [RUN_X], DOWN) == {LOAD}

    def test_a_task_that_reads_a_changed_model_loads_what_it_loads(self):
        found = traverse(with_sync(u1()), [Y], DOWN)
        assert set(found.found()) == {SYNC} | BELOW
        assert [(origin, step.edges[0].kind) for origin, step in found.reached[RAW].via] == [
            (SYNC, EdgeKind.LOADS)
        ]

    def test_a_task_reached_both_ways_loads_once_data_reaches_it(self):
        """run_x runs x and reads y. Reached first from x, it is reached again from y."""
        graph = u1()
        graph.add_edge(EdgeKind.CONSUMES, RUN_X, Y, NOTED)
        graph.add_edge(EdgeKind.LOADS, RUN_X, RAW, NOTED)
        assert reached(graph, [X], DOWN) == {RUN_X, LOAD}
        found = traverse(graph, [X, Y], DOWN)
        assert set(found.found()) == {RUN_X, LOAD} | BELOW
        assert found.reached[RAW].depth == 2
        # Each way in once: the second expansion does not take run_x's steps again
        assert [origin for origin, _ in found.reached[RUN_X].via] == [X, Y]
        assert [origin for origin, _ in found.reached[LOAD].via] == [RUN_X]
        assert [origin for origin, _ in found.reached[RAW].via] == [RUN_X]

    def test_what_a_closed_path_reached_is_opened_with_it(self):
        """x's task is part of a pipeline that loads raw.orders. Data reaches the task later,
        from y through z: the pipeline, reached before by the closed path, loads then."""
        graph = u1()
        graph.add_node(Node("model.shop.z", NodeKind.MODEL, "z"))
        graph.add_edge(EdgeKind.DEPENDS_ON, Y, "model.shop.z", DECLARED)
        graph.add_edge(EdgeKind.CONSUMES, RUN_X, "model.shop.z", NOTED)
        graph.add_node(Node("airflow:d", NodeKind.PIPELINE, "d", tool="airflow"))
        graph.add_edge(EdgeKind.PART_OF, RUN_X, "airflow:d", NOTED)
        graph.add_edge(EdgeKind.LOADS, "airflow:d", RAW, NOTED)
        assert reached(graph, [X], DOWN) == {RUN_X, LOAD, "airflow:d"}
        found = traverse(graph, [X, Y], DOWN)
        assert BELOW <= set(found.found())
        assert found.reached["airflow:d"].depth == 2 and found.reached[RAW].depth == 4
        assert [origin for origin, _ in found.reached["airflow:d"].via] == [RUN_X]

    def test_a_closed_path_keeps_its_depth_cap(self):
        found = traverse(with_sync(u1()), [X, Y], DOWN, max_depth=1)
        assert set(found.found()) == {RUN_X, SYNC} and found.truncated


class TestUpstream:
    def test_upstream_of_a_loaded_source_stops_at_what_loads_it(self):
        assert reached(u1(), [FCT], UP) == {STG, RAW, LOAD}

    def test_through_a_physical_table_too(self):
        assert reached(u1(through_table=True), [FCT], UP) == {STG, RAW, LOAD}

    def test_a_loader_that_reads_a_model_has_it_upstream(self):
        assert reached(with_sync(u1()), [FCT], UP) == {STG, RAW, LOAD, SYNC, Y}

    def test_a_changed_task_still_has_what_it_waits_for_and_what_that_runs(self):
        assert reached(u1(), [LOAD], UP) == {RUN_X, X}

    def test_a_task_reached_both_ways_follows_control_flow_once_opened(self):
        graph = u1()
        graph.add_node(Node("airflow:d.later", NodeKind.TASK, "later", tool="airflow"))
        graph.add_edge(EdgeKind.TASK_DEPENDS_ON, LOAD, "airflow:d.later", NOTED)
        assert reached(graph, [RAW], UP) == {LOAD}
        found = traverse(graph, [RAW, "airflow:d.later"], UP)
        assert set(found.found()) == {LOAD, RUN_X, X}
        assert [origin for origin, _ in found.reached[LOAD].via] == [RAW, "airflow:d.later"]


class TestImpact:
    def test_u1_a_changed_model_impacts_the_tasks_but_not_what_they_load(self):
        assert set(impact(u1(), [X]).nodes) == {RUN_X, LOAD}

    def test_nor_does_a_changed_column(self):
        assert set(impact(u1(), [f"{X}#id"]).nodes) == {RUN_X, LOAD}

    def test_a_changed_loader_impacts_what_it_loads_and_below(self):
        found = impact(u1(through_table=True), [LOAD])
        assert set(found.nodes) == BELOW
        assert all(found.nodes[ref].confidence is Confidence.DECLARED for ref in BELOW)

    def test_a_task_that_reads_a_changed_model_impacts_what_it_loads(self):
        found = impact(with_sync(u1()), [Y])
        assert set(found.nodes) == {SYNC} | BELOW
        assert [origin for origin, _ in found.nodes[RAW].via] == [SYNC]

    def test_a_task_reached_both_ways_impacts_what_it_loads_once(self):
        graph = u1()
        graph.add_edge(EdgeKind.CONSUMES, RUN_X, Y, NOTED)
        graph.add_edge(EdgeKind.LOADS, RUN_X, RAW, NOTED)
        assert set(impact(graph, [X]).nodes) == {RUN_X, LOAD}
        found = impact(graph, [X, Y])
        assert set(found.nodes) == {RUN_X, LOAD} | BELOW
        assert [origin for origin, _ in found.nodes[RUN_X].via] == [X, Y]
        # Each way in once: the second expansion does not take run_x's steps again
        assert [origin for origin, _ in found.nodes[LOAD].via] == [RUN_X]
        assert [origin for origin, _ in found.nodes[RAW].via] == [RUN_X]


class TestReview:
    """The review of a change to impact-shop's orders, with a task that runs it and a task after
    that one, which loads the raw customers source."""

    S = "model.impact_shop"
    CUSTOMERS = "source.impact_shop.shop.raw_customers"

    @pytest.fixture
    def root(self, tmp_path):
        return copy_impact_shop(tmp_path / "impact_shop")

    def impacted(self, root, *, reads: bool) -> set[str]:
        graph = index_project(root).graph
        for task in ("airflow:d.run_orders", "airflow:d.load_customers"):
            graph.add_node(Node(task, NodeKind.TASK, task.rsplit(".", 1)[1], tool="airflow"))
        graph.add_edge(EdgeKind.ORCHESTRATES, "airflow:d.run_orders", f"{self.S}.orders", NOTED)
        graph.add_edge(
            EdgeKind.TASK_DEPENDS_ON, "airflow:d.run_orders", "airflow:d.load_customers", NOTED
        )
        graph.add_edge(EdgeKind.LOADS, "airflow:d.load_customers", self.CUSTOMERS, NOTED)
        if reads:  # it also reads orders, as a reverse sync would
            graph.add_edge(EdgeKind.CONSUMES, "airflow:d.load_customers", f"{self.S}.orders", NOTED)
        changed = [ChangedFile("models/marts/orders.sql", FileStatus.MODIFIED)]
        result = review_changes(graph, changed, read_project(root))
        return {entry["id"] for entry in result["impacted"]}

    def test_what_a_task_after_the_change_loads_is_not_in_the_review(self, root):
        found = self.impacted(root, reads=False)
        assert {"airflow:d.run_orders", "airflow:d.load_customers"} <= found
        assert self.CUSTOMERS not in found and f"{self.S}.stg_customers" not in found

    def test_what_a_task_that_reads_the_change_loads_is(self, root):
        found = self.impacted(root, reads=True)
        assert {self.CUSTOMERS, f"{self.S}.stg_customers"} <= found
