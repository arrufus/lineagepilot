"""Work run a slice at a time after a graph loads, so requests are answered meanwhile (LP-uf9)."""

from __future__ import annotations

import asyncio
import gc
import time
import weakref

import pytest
from lineagepilot_core.graph.model import Column, MetadataGraph, Node, NodeKind
from lineagepilot_core.steps import Steps, finish

from lineagepilot_lsp.context import GraphContext
from lineagepilot_lsp.project import read_project
from lineagepilot_lsp.server import LineagePilotServer
from lineagepilot_lsp.slices import Slices

MODEL = "model.shop.customers"


def make_context(tmp_path) -> GraphContext:
    (tmp_path / "dbt_project.yml").write_text("name: shop\n")
    graph = MetadataGraph()
    graph.add_node(Node(MODEL, NodeKind.MODEL, "customers", package="shop"))
    graph.add_node(Node("model.shop.orders", NodeKind.MODEL, "orders", package="shop"))
    graph.add_column(
        Column(f"{MODEL}#email", MODEL, "email", pii_type="email", pii_detected_by="pattern")
    )
    return GraphContext(graph, read_project(tmp_path))


def make_server(context: GraphContext) -> LineagePilotServer:
    server = LineagePilotServer()
    server.project = context.project
    server.context = context
    return server


async def test_requests_are_answered_between_slices():
    answered = []

    def work():
        for _ in range(10):
            time.sleep(0.003)
            yield
        return "done"

    async def requests():
        while True:
            answered.append(time.perf_counter())
            await asyncio.sleep(0)

    task = asyncio.ensure_future(requests())
    await asyncio.sleep(0)
    before = len(answered)
    # About 30 ms of work in slices of about 5 ms: the other task runs in between
    assert await Slices(budget=0.005).run(work()) == "done"
    task.cancel()
    assert len(answered) - before >= 3


def stepping(log, name, steps):
    for _ in range(steps):
        time.sleep(0.002)
        log.append(name)
        yield
    return name


async def test_runs_take_turns_a_slice_at_a_turn_of_the_loop():
    """LP-qji: however many run, the loop is held for one slice at each turn."""
    log, turns = [], []

    async def requests():
        while True:
            turns.append(len(log))
            await asyncio.sleep(0)

    task = asyncio.ensure_future(requests())
    slices = Slices(budget=0.005)
    found = await asyncio.gather(
        slices.run(stepping(log, "a", 9)), slices.run(stepping(log, "b", 9))
    )
    task.cancel()
    assert found == ["a", "b"]
    assert log.index("b") < len(log) - 1 - log[::-1].index("a")  # each in turn
    # Steps of 2 ms in slices of 5: three steps of one run at a turn at most, not one slice
    # of each run
    held = [after - before for before, after in zip(turns, turns[1:], strict=False)]
    assert max(held) <= 3


async def test_a_run_cancelled_is_taken_no_further():
    log = []
    slices = Slices(budget=0.005)
    steps = stepping(log, "a", 100)
    run = asyncio.ensure_future(slices.run(steps))
    other = asyncio.ensure_future(slices.run(stepping(log, "b", 6)))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    run.cancel()
    steps.close()
    taken = log.count("a")
    assert await other == "b"
    assert log.count("a") == taken and slices.running() == 0


async def test_steps_that_raise_raise_in_their_run():
    def broken():
        yield
        raise KeyError("x")

    slices = Slices()
    with pytest.raises(KeyError):
        await slices.run(broken())
    assert await slices.run(stepping([], "after", 1)) == "after"


async def test_stopped_at_shutdown_no_run_waits_for_ever():
    slices = Slices(budget=0.001)
    run = asyncio.ensure_future(slices.run(stepping([], "a", 1000)))
    await asyncio.sleep(0)
    slices._task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run


def test_the_pii_index_is_built_a_step_at_a_time(tmp_path):
    context = make_context(tmp_path)
    taken = sum(1 for _ in context.build_pii())
    assert taken > 1
    assert context.pii_badge(MODEL) and not context.pii_badge("model.shop.orders")
    assert list(context.pii.indicators) == [f"{MODEL}#email"]


def test_the_lens_does_not_wait_for_the_pii_index_and_a_request_does(tmp_path):
    context = make_context(tmp_path)
    steps = context.build_pii()
    next(steps)
    assert not context.pii_badge(MODEL)  # still being built: the lens goes without its badge
    assert context.has_pii(MODEL)  # a request that needs it finishes it
    assert context.pii_badge(MODEL)
    assert list(steps) == []  # and the steps then end
    # Not being built, as where no server builds it: the lens waits for it
    assert make_context(tmp_path).pii_badge(MODEL)


def forever(closed: list[str], name: str) -> Steps[None]:
    try:
        while True:
            yield
    finally:
        closed.append(name)


async def test_releasing_the_graph_stops_the_rules_and_lets_it_go(tmp_path):
    """A run's steps hold the graph; the next graph must not load beside it."""
    context = make_context(tmp_path)
    server = make_server(context)
    graph = weakref.ref(context.graph)
    closed: list[str] = []
    server._rules_steps = lambda context, pii: forever(closed, context.project.name)
    server.refresh_rules()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    del context
    server.release_graph()
    assert closed == ["shop"]
    assert server._rules_run is None
    assert graph() is None


async def test_a_run_of_the_rules_started_again_stops_the_one_before(tmp_path):
    server = make_server(make_context(tmp_path))
    closed: list[str] = []
    names = iter(["first", "second"])
    server._rules_steps = lambda context, pii: forever(closed, next(names))
    server.refresh_rules()
    await asyncio.sleep(0)
    await asyncio.sleep(0)  # the run, then its first slice
    server.refresh_rules()  # a new rule pack
    assert closed == ["first"]
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    server.stop_rules()
    assert closed == ["first", "second"]


async def test_the_pii_index_then_the_rules(tmp_path):
    context = make_context(tmp_path)
    server = make_server(context)
    refreshed, sent = [], []
    server.refresh_code_lenses = lambda: refreshed.append(context.pii_built())
    server.notify_index_updated = lambda: None
    server._send_diagnostics = lambda uri, diagnostics: sent.append(uri)
    server.refresh_rules()
    # Being built from the start, before the run's first slice: a lens does not wait for it
    assert not context.pii_badge(MODEL)
    try:
        while server._rules_run is not None:
            await asyncio.sleep(0)
    finally:
        gc.unfreeze()  # the run freezes what it built, as after a graph loads
    assert refreshed == [True]  # the lenses are asked for again once it is built
    assert context.pii_badge(MODEL)
    assert server.evaluation is not None and server.evaluation.findings


async def test_once_it_has_published_the_run_reads_ahead_where_nodes_are(tmp_path, monkeypatch):
    """A review places thousands of nodes by their YAML entries (LP-6ny): the run that follows a
    graph reads their files once its diagnostics are sent, and before it says it is done."""
    from lineagepilot_lsp import locate

    context = make_context(tmp_path)
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "exposures.yml").write_text("exposures:\n  - name: dashboard\n")
    exposure = Node(
        "exposure.shop.dashboard", NodeKind.EXPOSURE, "dashboard", file_path="models/exposures.yml"
    )
    context.graph.add_node(exposure)
    server = make_server(context)
    server.published = {"file:///gone.sql": 1}  # so that the run sends something
    events = []
    entries = locate.yaml_entries
    monkeypatch.setattr(locate, "yaml_entries", lambda text: events.append("read") or entries(text))
    server.refresh_code_lenses = lambda: None
    server.notify_index_updated = lambda: events.append("updated")
    server._send_diagnostics = lambda uri, diagnostics: events.append("sent")
    server.refresh_rules()
    try:
        while server._rules_run is not None:
            await asyncio.sleep(0)
    finally:
        gc.unfreeze()  # the run freezes what it built, as after a graph loads
    assert events == ["sent", "read", "updated"]
    assert context.location(exposure.id)["range"] is not None
    assert events == ["sent", "read", "updated"]  # placed from what was read ahead


def test_publishing_stopped_halfway_leaves_published_true(tmp_path):
    server = make_server(make_context(tmp_path))
    sent = []
    server._send_diagnostics = lambda uri, diagnostics: sent.append((uri, diagnostics))
    server.published = {"file:///gone.sql": 1}
    found = {"file:///a.sql": [{"message": "a"}], "file:///b.sql": [{"message": "b"}]}
    steps = server._publish_steps(found)
    for _ in range(3):
        next(steps)
    steps.close()  # a new graph, or a new rule pack
    assert sent == [("file:///gone.sql", []), ("file:///a.sql", [{"message": "a"}])]
    assert list(server.published) == ["file:///a.sql"]
    sent.clear()
    finish(server._publish_steps(found))  # the next run sends only what was not sent
    assert sent == [("file:///b.sql", [{"message": "b"}])]
    assert list(server.published) == ["file:///a.sql", "file:///b.sql"]
