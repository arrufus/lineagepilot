"""D-ai through the server (task 11.6): the Airflow and OpenLineage readers' scans, linked a slice
at a time in whichever order they finish, read again, stopped part way, or failed, always leave the
graph as linking both does. A job of Airflow's OpenLineage integration adds its datasets to the
Airflow reader's task while that reader's part is in the graph, and is a task of its own while it
is not; neither leaves an edge to a node that is gone."""

from __future__ import annotations

import asyncio
import json
import shutil
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import REPO
from lineagepilot_core.graph.model import AIRFLOW, OPENLINEAGE, Confidence, EdgeKind, Origin
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.common.scan_file import write_scan
from lineagepilot_core.readers.registry import READERS

from lineagepilot_lsp.context import GraphContext
from lineagepilot_lsp.project import read_project
from lineagepilot_lsp.readers import ReaderRunner, ReaderStage
from lineagepilot_lsp.server import LineagePilotServer, _manifest_key
from lineagepilot_lsp.slices import Slices

# Its OpenLineage files, with a run of the ingest DAG's task (task 11.7)
SHOP = REPO / "fixtures" / "impact-shop"
LOAD = "airflow:ingest.load_orders"
STAND_IN = "openlineage:default/ingest.load_orders"
RAW_ORDERS = "source.impact_shop.shop.raw_orders"


@pytest.fixture
def shop(tmp_path) -> Path:
    root = tmp_path / "impact_shop"
    ignore = shutil.ignore_patterns("changes", "make_fixture.py", "PROVENANCE.json")
    shutil.copytree(SHOP, root, ignore=ignore)
    return root


def state(graph) -> tuple:
    """Everything in a graph, in an order that does not depend on the order it was added in."""
    nodes = sorted(
        (
            n.id,
            n.kind.value,
            n.tool,
            n.subkind,
            n.name,
            n.file_path,
            tuple(n.config_paths),
            json.dumps(n.properties, sort_keys=True, default=str),
        )
        for n in graph.nodes.values()
    )
    edges = sorted(
        (e.kind.value, e.upstream, e.downstream, tuple(sorted(map(repr, e.evidence))))
        for e in graph.edges
    )
    return (
        nodes,
        edges,
        sorted(map(repr, graph.unresolved)),
        sorted((tool, repr(summary)) for tool, summary in graph.readers.items()),
    )


def no_dangling(graph) -> None:
    for edge in graph.edges:
        for end in (edge.upstream, edge.downstream):
            assert end in graph.nodes or end in graph.columns, edge


class Workspace:
    """The shop, its two readers' scans, and a server to link them with."""

    def __init__(self, root: Path, tmp_path: Path) -> None:
        self.root, self.tmp_path = root, tmp_path
        self.scans = {
            tool: READERS[tool].read(root, root, list(READERS[tool].default_paths), None)
            for tool in (AIRFLOW, OPENLINEAGE)
        }
        self.held = 0

    def expected(self, *tools: str) -> tuple:
        """The graph with each of these readers linked, in the core, and the others not read."""
        graph = index_project(self.root).graph
        for tool in (AIRFLOW, OPENLINEAGE):
            if tool not in tools:
                READERS[tool].mark_not_analysed(
                    graph, f"{READERS[tool].files} could not be read: x"
                )
        for tool in tools:
            READERS[tool].link(graph, self.scans[tool])
        return state(graph)

    def server(self, *order: str) -> LineagePilotServer:
        """A server with both readers' scans held, to be linked in this order, a step a slice."""
        project = read_project(self.root)
        server = LineagePilotServer()
        server.project = project
        server.index = SimpleNamespace(columns=None, indexing=False)
        server.refresh_code_lenses = lambda: None
        server.notify_index_updated = lambda: None
        server.slices = Slices(budget=0)
        server.context = GraphContext(index_project(self.root).graph, project)
        for tool in order:
            runner = ReaderRunner(
                READERS[tool], project, self.root, [], self.tmp_path / "scans" / tool, print
            )
            server.readers[tool] = runner
            self.hold(server, tool)
        return server

    def hold(self, server: LineagePilotServer, tool: str) -> ReaderRunner:
        """Give the reader's runner a finished scan, as its child process leaves it."""
        runner = server.readers[tool]
        runner.directory.mkdir(parents=True, exist_ok=True)
        self.held += 1
        path = runner.directory / f"scan-{self.held}.json"
        write_scan(self.scans[tool], path)
        runner.stage, runner.scan = ReaderStage.DONE, path
        runner.manifest_key = _manifest_key(server.context.graph)
        return runner

    async def again(self, server: LineagePilotServer, tool: str) -> None:
        """The reader's files are read again, and its new scan linked."""
        server.reader_changed(self.hold(server, tool))
        await server.links_done()

    async def stopped(self, server: LineagePilotServer, tool: str) -> None:
        """The reader's scan is linked part way, until OpenLineage's evidence is off Airflow's
        task, then a new one comes, and is linked."""
        server.reader_changed(self.hold(server, tool))
        deadline = time.monotonic() + 10
        while not (_stepping(server, tool) and not _observed(server.context.graph)):
            assert time.monotonic() < deadline, "timed out"
            await asyncio.sleep(0)  # a step a turn
        await self.again(server, tool)


def _stepping(server: LineagePilotServer, tool: str) -> bool:
    """Whether the reader's scan is being linked, its steps begun."""
    run = server._link_run
    return run is not None and run[1].reader.tool == tool and run[2] is not None


def _observed(graph) -> bool:
    """Whether Airflow's task has OpenLineage's evidence on an edge."""
    if LOAD not in graph.nodes:
        return False
    return any(
        e.origin is Origin.OPENLINEAGE for edge in graph.out_edges(LOAD) for e in edge.evidence
    )


@pytest.fixture
def workspace(shop, tmp_path) -> Workspace:
    return Workspace(shop, tmp_path)


class TestThroughTheServer:
    @pytest.mark.parametrize("order", [(AIRFLOW, OPENLINEAGE), (OPENLINEAGE, AIRFLOW)])
    async def test_in_either_order_the_job_is_on_the_airflow_task(self, workspace, order):
        server = workspace.server(*order)
        server.link_readers()
        await server.links_done()
        graph = server.context.graph
        assert all(r.stage is ReaderStage.DONE for r in server.readers.values())
        assert STAND_IN not in graph.nodes
        edge = next(
            e
            for e in graph.out_edges(LOAD)
            if (e.kind, e.downstream) == (EdgeKind.LOADS, RAW_ORDERS)
        )
        assert [(e.origin, e.confidence) for e in edge.evidence] == [
            (Origin.DAG_STATIC, Confidence.HEURISTIC),
            (Origin.OPENLINEAGE, Confidence.OBSERVED),
        ]
        assert state(graph) == workspace.expected(AIRFLOW, OPENLINEAGE)
        no_dangling(graph)

    @pytest.mark.parametrize("tool", [AIRFLOW, OPENLINEAGE])
    async def test_either_read_again_leaves_the_graph_as_it_was(self, workspace, tool):
        server = workspace.server(AIRFLOW, OPENLINEAGE)
        server.link_readers()
        await server.links_done()
        both = workspace.expected(AIRFLOW, OPENLINEAGE)
        await workspace.again(server, tool)
        assert state(server.context.graph) == both
        await workspace.again(server, tool)
        assert state(server.context.graph) == both

    @pytest.mark.parametrize("tool", [AIRFLOW, OPENLINEAGE])
    async def test_a_link_stopped_part_way_and_begun_again(self, workspace, tool):
        server = workspace.server(AIRFLOW, OPENLINEAGE)
        server.link_readers()
        await server.links_done()
        assert _observed(server.context.graph)
        await workspace.stopped(server, tool)
        assert _observed(server.context.graph)
        assert state(server.context.graph) == workspace.expected(AIRFLOW, OPENLINEAGE)
        no_dangling(server.context.graph)

    async def test_both_read_again_at_once(self, workspace):
        server = workspace.server(OPENLINEAGE, AIRFLOW)
        server.link_readers()
        await asyncio.sleep(0)
        server.reader_changed(workspace.hold(server, AIRFLOW))
        server.reader_changed(workspace.hold(server, OPENLINEAGE))
        await server.links_done()
        assert state(server.context.graph) == workspace.expected(AIRFLOW, OPENLINEAGE)

    @pytest.mark.parametrize("failed, kept", [(AIRFLOW, OPENLINEAGE), (OPENLINEAGE, AIRFLOW)])
    async def test_a_reader_that_fails_takes_out_only_its_own(self, workspace, failed, kept):
        server = workspace.server(AIRFLOW, OPENLINEAGE)
        server.link_readers()
        await server.links_done()
        runner = server.readers[failed]
        runner.stage, runner.message = ReaderStage.FAILED, "x"
        server.reader_changed(runner)
        await server.links_done()
        graph = server.context.graph
        assert state(graph) == workspace.expected(kept)
        no_dangling(graph)
        # With Airflow's part out, the job is a task of its own; with OpenLineage's, Airflow's
        # task has only its own evidence
        if failed == AIRFLOW:
            assert LOAD not in graph.nodes and STAND_IN in graph.nodes
        else:
            assert LOAD in graph.nodes and not _observed(graph)
        # and read again, it is as before
        await workspace.again(server, failed)
        assert state(graph) == workspace.expected(AIRFLOW, OPENLINEAGE)
