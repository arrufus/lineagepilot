"""D-ai (task 11.6): a job of Airflow's OpenLineage integration, named ``<dag_id>.<task_id>`` for a
task the Airflow reader has, adds its datasets to that task as ``observed`` edges, with no node of
its own; with no such task, it is a task like any other. Whichever reader links last, and whichever
links again alone, the graph is the same; and taking either reader's part out leaves nothing of it.
"""

from __future__ import annotations

import itertools

import pytest
from openlineage_support import (
    RAW_CUSTOMERS,
    RAW_ORDERS,
    airflow_task,
    job_type,
    lines,
    make_shop,
    ours,
    out,
    run_event,
    state,
    table,
    unknowns,
    write,
)

from lineagepilot_core.graph.model import (
    AIRFLOW,
    OPENLINEAGE,
    Confidence,
    EdgeKind,
    Origin,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.registry import READERS
from lineagepilot_core.steps import finish

LOAD = "airflow:ingest.load_orders"
STAND_IN = "openlineage:default/ingest.load_orders"
INGEST = "openlineage/ingest.jsonl"


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop", openlineage=True)


class Readers:
    """The two readers' reads of a workspace, and a graph each test links them into."""

    def __init__(self, root):
        self.root = root
        self.airflow, self.openlineage = READERS[AIRFLOW], READERS[OPENLINEAGE]
        self.scans = {
            AIRFLOW: self.airflow.read(root, root, list(self.airflow.default_paths), None),
            OPENLINEAGE: self.openlineage.read(root, root, ["."], None),
        }

    def graph(self, *steps: str):
        """A new graph, with each reader linked, or turned off (``-airflow``), in this order."""
        graph = index_project(self.root).graph
        for step in steps:
            self.apply(graph, step)
        return graph

    def apply(self, graph, step: str) -> None:
        tool = step.lstrip("-")
        reader = READERS[tool]
        if step.startswith("-"):
            reader.mark_not_analysed(graph, "off")
        else:
            reader.link(graph, self.scans[tool])


@pytest.fixture
def readers(shop):
    return Readers(shop)


def no_dangling(graph) -> None:
    for edge in graph.edges:
        for end in (edge.upstream, edge.downstream):
            assert end in graph.nodes or end in graph.columns, edge
    for unknown in graph.unresolved:
        if unknown.subject.startswith(("airflow:", "openlineage:")):
            assert unknown.subject in graph.nodes or unknown.evidence.origin in (
                Origin.OPENLINEAGE,
                Origin.DAG_STATIC,
            ), unknown


class TestOnTheAirflowTask:
    def test_its_datasets_are_the_airflow_task_s_edges(self, readers):
        graph = readers.graph(AIRFLOW, OPENLINEAGE)
        # No node of its own, nor its DAG's pipeline, which has no other task
        assert STAND_IN not in graph.nodes and "openlineage:default/ingest" not in graph.nodes
        edge = out(graph, LOAD)[(EdgeKind.LOADS, RAW_ORDERS)]
        # The DAG file's SQL names the table in part; the run confirms it (D-ai)
        assert [(e.origin, e.confidence) for e in edge.evidence] == [
            (Origin.DAG_STATIC, Confidence.HEURISTIC),
            (Origin.OPENLINEAGE, Confidence.OBSERVED),
        ]
        assert edge.confidence is Confidence.OBSERVED
        assert graph.nodes[LOAD].properties["notes"][-2:] == [
            "its OpenLineage events are read from openlineage/ingest.jsonl, whose newest event "
            "is from 2026-12-20T06:01:12Z",
            "1 of its datasets matches no dbt relation, so it is not linked",
        ]

    def test_the_summaries_count_their_own(self, readers):
        graph = readers.graph(AIRFLOW, OPENLINEAGE)
        alone = readers.graph(AIRFLOW)
        # Airflow's counts nothing of OpenLineage's
        assert graph.airflow == alone.airflow
        summary = graph.readers[OPENLINEAGE]
        # The edge on Airflow's task is one of OpenLineage's links, with the Spark job's and the
        # export's
        assert (summary.pipelines, summary.tasks, summary.links) == (2, 2, 3)

    def test_a_job_whose_task_the_reader_does_not_have_is_a_task_of_its_own(self, shop):
        files = {
            INGEST: lines(
                airflow_task("ingest", "not_a_task", [], [table("impact_shop.main_raw.raw_orders")])
            )
        }
        readers = Readers(write(shop, files))
        graph = readers.graph(AIRFLOW, OPENLINEAGE)
        task = "openlineage:default/ingest.not_a_task"
        assert (EdgeKind.LOADS, RAW_ORDERS) in out(graph, task)
        assert graph.nodes["openlineage:default/ingest"].subkind == "job"

    def test_a_job_of_another_integration_is_a_node(self, shop):
        """Only Airflow's integration's jobs are Airflow's tasks."""
        job = run_event(
            "ingest.load_orders",
            [],
            [table("impact_shop.main_raw.raw_customers")],
            job_facets={"jobType": job_type("SPARK", "JOB")},
        )
        readers = Readers(write(shop, {INGEST: lines(job)}))
        graph = readers.graph(AIRFLOW, OPENLINEAGE)
        assert (EdgeKind.LOADS, RAW_CUSTOMERS) in out(
            graph, "openlineage:default/ingest.load_orders.ingest.load_orders"
        )
        assert (EdgeKind.LOADS, RAW_CUSTOMERS) not in out(graph, LOAD)

    def test_its_unknowns_are_the_task_s(self, shop):
        job = airflow_task("ingest", "load_orders", [], [table("impact_shop.main.orders")])
        readers = Readers(write(shop, {INGEST: lines(job)}))
        graph = readers.graph(AIRFLOW, OPENLINEAGE)
        ((subject, label, _),) = unknowns(graph)
        assert (subject, label) == (LOAD, "table dbt builds")
        assert graph.readers[OPENLINEAGE].unknowns == 1
        # And they go with the task, or the read
        READERS[OPENLINEAGE].unlink(graph)
        assert unknowns(graph) == []

    def test_a_job_of_the_dbt_integration_is_counted_not_read(self, shop):
        dbt = run_event(
            "ingest.load_orders",
            [],
            [table("impact_shop.main.orders")],
            job_facets={"jobType": job_type("DBT", "MODEL")},
        )
        readers = Readers(write(shop, {INGEST: lines(dbt)}))
        for graph in (readers.graph(AIRFLOW, OPENLINEAGE), readers.graph(OPENLINEAGE)):
            assert STAND_IN not in graph.nodes and unknowns(graph) == []
            assert (
                graph.readers[OPENLINEAGE]
                .problems[0]
                .startswith("1 job is of OpenLineage's dbt integration, counted, not read")
            )


ORDERS = [
    (AIRFLOW, OPENLINEAGE),
    (OPENLINEAGE, AIRFLOW),
    # One read again alone, the other unchanged
    (AIRFLOW, OPENLINEAGE, AIRFLOW),
    (OPENLINEAGE, AIRFLOW, OPENLINEAGE),
    (AIRFLOW, OPENLINEAGE, OPENLINEAGE),
    (OPENLINEAGE, AIRFLOW, AIRFLOW),
    (OPENLINEAGE, OPENLINEAGE, AIRFLOW, OPENLINEAGE, AIRFLOW),
    # Airflow turned off and on again in between
    (OPENLINEAGE, AIRFLOW, f"-{AIRFLOW}", AIRFLOW),
    (AIRFLOW, f"-{AIRFLOW}", OPENLINEAGE, AIRFLOW),
    (OPENLINEAGE, f"-{OPENLINEAGE}", AIRFLOW, OPENLINEAGE),
]


class TestWhicheverLinksLast:
    @pytest.mark.parametrize("steps", ORDERS, ids="-then-".join)
    def test_the_graph_is_the_same(self, readers, steps):
        expected = readers.graph(AIRFLOW, OPENLINEAGE)
        graph = readers.graph(*steps)
        assert state(graph) == state(expected)
        no_dangling(graph)

    @pytest.mark.parametrize(
        "first, then", list(itertools.permutations([OPENLINEAGE, f"-{AIRFLOW}"]))
    )
    def test_with_airflow_off_it_is_a_task_of_its_own(self, readers, first, then):
        graph = readers.graph(AIRFLOW, first, then)
        assert state(graph) == state(readers.graph(f"-{AIRFLOW}", OPENLINEAGE))
        assert (EdgeKind.LOADS, RAW_ORDERS) in out(graph, STAND_IN)
        assert graph.nodes["openlineage:default/ingest"].subkind == "dag"
        no_dangling(graph)

    def test_with_openlineage_off_airflow_s_part_is_as_it_was(self, readers):
        for steps in [(AIRFLOW, OPENLINEAGE), (OPENLINEAGE, AIRFLOW)]:
            graph = readers.graph(*steps, f"-{OPENLINEAGE}")
            assert state(graph) == state(readers.graph(AIRFLOW, f"-{OPENLINEAGE}"))
            assert not any(
                e.origin is Origin.OPENLINEAGE for edge in graph.edges for e in edge.evidence
            )
            assert not ours(graph) and not unknowns(graph)
            assert all(
                not n.startswith("its OpenLineage") for n in graph.nodes[LOAD].properties["notes"]
            )
            no_dangling(graph)

    def test_an_edge_only_openlineage_gave_goes_with_it(self, shop):
        job = airflow_task(
            "ingest", "load_orders", [], [table("impact_shop.main_raw.raw_customers")]
        )
        readers = Readers(write(shop, {INGEST: lines(job)}))
        graph = readers.graph(AIRFLOW, OPENLINEAGE)
        assert (EdgeKind.LOADS, RAW_CUSTOMERS) in out(graph, LOAD)
        READERS[OPENLINEAGE].unlink(graph)
        assert (EdgeKind.LOADS, RAW_CUSTOMERS) not in out(graph, LOAD)
        assert (EdgeKind.LOADS, RAW_ORDERS) in out(graph, LOAD)  # Airflow's own

    def test_in_steps_it_is_the_link(self, readers):
        """As the server links: a step at a time, Airflow's summary saying its files are still
        being read until the last step, with OpenLineage's part put back by then."""
        expected = readers.graph(OPENLINEAGE, AIRFLOW)
        graph = readers.graph(OPENLINEAGE)
        steps = readers.airflow.link_in_steps(graph, readers.scans[AIRFLOW], "reading")
        taken = 0
        while True:
            try:
                next(steps)
            except StopIteration:
                break
            taken += 1
            assert graph.airflow.reason == "reading"
        assert taken > 3 and state(graph) == state(expected)
        # And OpenLineage's, in steps, over Airflow's
        finish(readers.openlineage.link_in_steps(graph, readers.scans[OPENLINEAGE], "reading"))
        assert state(graph) == state(expected)

    def test_a_stopped_link_is_put_right_by_the_next(self, readers):
        """The server stops a link when a new read comes: what it left is replaced whole."""
        expected = readers.graph(AIRFLOW, OPENLINEAGE)
        for tool in (AIRFLOW, OPENLINEAGE):
            for stop in range(1, 40, 7):
                graph = readers.graph(AIRFLOW, OPENLINEAGE)
                steps = READERS[tool].link_in_steps(graph, readers.scans[tool], "reading")
                for _ in range(stop):
                    if next(steps, StopIteration) is StopIteration:
                        break
                steps.close()
                readers.apply(graph, tool)
                assert state(graph) == state(expected), (tool, stop)
