"""The lineage/* requests over a loaded graph (task 2.3, design section 9).

Each handler takes params already validated against the shared schema and returns a
plain dict in the shape the schema gives its result. Errors use the protocol's codes:
``NotReady`` when no graph is loaded, ``UnknownNode`` for an ID the graph does not have.
"""

from __future__ import annotations

import contextlib
import functools
import gc
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, TypeVar

from lineagepilot_core.analysis.baseline import ManifestBaseline
from lineagepilot_core.analysis.review import BaseRef, ChangedFile, FileStatus, review_changes
from lineagepilot_core.analysis.traversal import Direction, Granularity, Step, steps, traverse
from lineagepilot_core.export import (
    ExportFormat,
    export_graph,
    graph_view,
    pii_inventory_csv,
    pii_inventory_markdown,
    safe_filename,
)
from lineagepilot_core.export.graph import to_json
from lineagepilot_core.graph.model import NodeKind, weakest
from lineagepilot_core.readers.airflow.view import airflow_view
from lineagepilot_core.readers.registry import CONSUMER_READERS, PIPELINE_READERS
from lineagepilot_core.readers.views import consumers_view, pipelines_view
from pygls.exceptions import JsonRpcServerError
from pygls.uris import to_fs_path

from lineagepilot_lsp import protocol
from lineagepilot_lsp.context import GraphContext, clip
from lineagepilot_lsp.project import DbtProject, relative_to_project

DEFAULT_MAX_NODES = 2000

_Handler = TypeVar("_Handler", bound=Callable[..., dict[str, Any]])


def _batched(handler: _Handler) -> _Handler:
    """A request that places many nodes: its locations are found in one batch (task 7.10), and
    the collector waits until it is answered (``collector_paused``)."""

    @functools.wraps(handler)
    def placed(ctx: GraphContext, *args: Any, **kwargs: Any) -> dict[str, Any]:
        with ctx.batch(), collector_paused():
            return handler(ctx, *args, **kwargs)

    return placed  # type: ignore[return-value]


# The pauses taken and not yet ended, and whether the collector was on before the first
_pauses = 0
_was_enabled = False


@contextlib.contextmanager
def collector_paused() -> Iterator[None]:
    """The garbage collector off while a request builds its answer, and on again after if it was
    on before (LP-6ny).

    A review of 100 models at 5,000 models with every reader on builds 10,000 rows, each a few
    dicts and lists. The collector ran again and again over the rows built so far, and took 0.1 s
    of the review's 0.36 s. The answer is plain JSON, which reference counting frees once it is
    sent; a cycle made meanwhile is collected once the collector is on again.

    The pauses are counted, and the collector is on again when the last ends. So one may end
    before another that began after it: a reader's link keeps the collector paused across the
    event loop's turns, while requests take and end their own (LP-5lr). What is made while a link
    runs is frozen with what the link made. Only the event loop's thread takes them.
    """
    global _pauses, _was_enabled
    if _pauses == 0:
        _was_enabled = gc.isenabled()
        gc.disable()
    _pauses += 1
    try:
        yield
    finally:
        _pauses -= 1
        if _pauses == 0 and _was_enabled:
            gc.enable()


def unknown_node(ref: str) -> JsonRpcServerError:
    return JsonRpcServerError(
        f"{ref} is not in the lineage graph; it may have changed since it was read",
        protocol.ErrorCode.UNKNOWN_NODE,
    )


def _directions(direction: str) -> list[Direction]:
    if direction == "both":
        return [Direction.UPSTREAM, Direction.DOWNSTREAM]
    return [Direction(direction)]


def _edge_json(ctx: GraphContext, origin: str, step: Step, direction: Direction) -> dict[str, Any]:
    """The step from ``origin`` to ``step.ref``, as an edge in data-flow order."""
    if direction is Direction.DOWNSTREAM:
        upstream, downstream = origin, step.ref
    else:
        upstream, downstream = step.ref, origin
    edges = step.edges
    relation = None
    if len(edges) > 1:  # through the physical table a source shares with its builder
        ends = {edges[0].upstream, edges[0].downstream} & {edges[1].upstream, edges[1].downstream}
        relation = next(iter(ends), None)
    return {
        "kind": edges[0].kind.value,
        "upstream": upstream,
        "downstream": downstream,
        "relation": relation,
        "confidence": weakest(*(e.confidence for e in edges)).value,
        "origins": sorted({ev.origin.value for e in edges for ev in e.evidence}),
        "transformation": clip(edges[0].transformation) if len(edges) == 1 else None,
    }


@_batched
def graph(ctx: GraphContext, params: protocol.GraphParams) -> dict[str, Any]:
    granularity = Granularity(params.granularity)
    known = ctx.graph.columns if granularity is Granularity.COLUMN else ctx.graph.nodes
    if params.root not in known:
        raise unknown_node(params.root)
    nodes = {params.root: ctx.node_json(params.root, "root", 0)}
    edges: dict[tuple[str, str, str], dict[str, Any]] = {}
    truncated = False
    for direction in _directions(params.direction):
        found = traverse(
            ctx.graph,
            [params.root],
            direction,
            granularity,
            max_depth=params.depth,
            max_nodes=params.max_nodes or DEFAULT_MAX_NODES,
        )
        truncated |= found.truncated
        for ref, reached in found.reached.items():
            if ref not in nodes:
                nodes[ref] = ctx.node_json(ref, direction.value, reached.depth)
            for origin, step in reached.via:
                edge = _edge_json(ctx, origin, step, direction)
                edges[(edge["kind"], edge["upstream"], edge["downstream"])] = edge
    return {
        "root": params.root,
        "direction": params.direction,
        "granularity": params.granularity,
        "nodes": list(nodes.values()),
        "edges": [edges[key] for key in sorted(edges)],
        "truncated": truncated,
        "unknowns": ctx.unknowns_json(list(nodes)),
    }


@_batched
def impact(ctx: GraphContext, params: protocol.ImpactParams, column_stage: str) -> dict[str, Any]:
    for ref in params.targets:
        if ref not in ctx.graph.nodes and ref not in ctx.graph.columns:
            raise unknown_node(ref)
    found = ctx.impact(params.targets, max_depth=params.max_depth)
    nodes = []
    for hit in found.nodes.values():
        node = ctx.graph.nodes[hit.id]
        nodes.append(
            {
                "id": hit.id,
                "kind": hit.kind_name,
                "name": clip(node.name),
                "depth": hit.depth,
                "granularity": hit.granularity.value,
                "confidence": hit.confidence.value,
                "columns": list(hit.columns),
                "reason": clip(hit.reason),
                "location": ctx.location(hit.id),
                "owner": clip(node.owner),
                "tool": node.tool,
                "subkind": node.subkind,
            }
        )
    result = {
        "targets": list(found.targets),
        "truncated": found.truncated,
        "counts": found.counts(),
        "nodes": nodes,
        "unknowns": [
            {"subject": u.subject, "reference": clip(u.reference), "reason": clip(u.reason)}
            for u in found.unknowns
        ],
        "columnLineage": column_stage,
    }
    if found.checks:
        result["pullRequestOnly"] = found.checks.to_json()
    return result


def export(ctx: GraphContext, params: protocol.ExportParams) -> dict[str, Any]:
    project = ctx.graph.project_name or ctx.project.name or "lineage"
    if params.format in ("pii-markdown", "pii-csv"):
        markdown = params.format == "pii-markdown"
        content = (pii_inventory_markdown if markdown else pii_inventory_csv)(ctx.graph, ctx.pii)
        filename = safe_filename(f"{project}-pii-inventory", "md" if markdown else "csv")
        return {
            "format": params.format,
            "filename": filename,
            "content": content,
            "nodes": len(ctx.pii.nodes()),
            "edges": 0,
        }
    node_ids = None
    if params.root is not None:
        if params.root not in ctx.graph.nodes:
            raise unknown_node(params.root)
        node_ids = {params.root}
        for direction in _directions(params.direction or "both"):
            node_ids.update(
                traverse(ctx.graph, [params.root], direction, max_depth=params.depth or 3).reached
            )
    view = graph_view(ctx.graph, node_ids)
    fmt = ExportFormat(params.format)
    stem = f"{project}-{ctx.graph.nodes[params.root].name}" if params.root else f"{project}-lineage"
    # JSON without its last line break, which the extension adds as it saves the file: adding it
    # here would copy the whole text, 21 MB at 5,000 models with every reader on (LP-1uhu)
    content = to_json(view, end="") if fmt is ExportFormat.JSON else export_graph(view, fmt)
    return {
        "format": params.format,
        "filename": safe_filename(stem, fmt.extension),
        "content": content,
        "nodes": len(view.nodes),
        "edges": len(view.edges),
    }


def nodes_for_file(ctx: GraphContext, params: protocol.NodesForFileParams) -> dict[str, Any]:
    path = to_fs_path(params.uri)  # None for an untitled or virtual document
    if not path:
        return {"nodes": []}
    nodes = [n for n in ctx.nodes_for_file(Path(path)) if n.kind is not NodeKind.RELATION]
    return {"nodes": [ctx.node_json(n.id, "root", 0) for n in nodes]}


def node(ctx: GraphContext, params: protocol.NodeParams) -> dict[str, Any]:
    """One node or column, its columns, and its direct neighbour counts (the graph view's
    detail panel and column picker)."""
    ref = params.id
    if ref in ctx.graph.columns:
        granularity, columns = Granularity.COLUMN, []
    elif ref in ctx.graph.nodes:
        granularity = Granularity.MODEL
        ordered = sorted(
            ctx.graph.columns_of(ref), key=lambda c: (c.ordinal is None, c.ordinal or 0, c.name)
        )
        indicators = ctx.pii.indicators
        columns = [
            {
                "id": c.id,
                "name": clip(c.name),
                "dataType": clip(c.data_type),
                "description": clip(c.description),
                "pii": bool(c.pii_type) or (c.id in indicators and not indicators[c.id].masked),
                "tests": c.test_count,
            }
            for c in ordered
        ]
    else:
        raise unknown_node(ref)
    return {
        "node": ctx.node_json(ref, "root", 0),
        "columns": columns,
        "upstream": sum(1 for _ in steps(ctx.graph, ref, Direction.UPSTREAM, granularity)),
        "downstream": sum(1 for _ in steps(ctx.graph, ref, Direction.DOWNSTREAM, granularity)),
    }


@_batched
def airflow(ctx: GraphContext, params: protocol.AirflowParams, stage: str) -> dict[str, Any]:
    """The DAGs and tasks touching some nodes, or all of them, and where to open each."""
    view = airflow_view(ctx.graph, params.nodes)
    for dag in view["dags"]:
        dag["location"] = ctx.location(dag["id"])
        for task in dag["tasks"]:
            task["location"] = ctx.location(task["id"])
    return {"stage": stage, **view}


@_batched
def pipelines(
    ctx: GraphContext, params: protocol.PipelinesParams, readers: list[dict[str, Any]]
) -> dict[str, Any]:
    """The pipelines and tasks touching some nodes, or all of them, of every reader of pipelines
    or the tools asked for, and where to open each (protocol 2). A reader of consumers, such as
    Looker's, is not one (task 9.2)."""
    view = pipelines_view(ctx.graph, params.nodes, params.tools)
    for pipeline in view["pipelines"]:
        pipeline["location"] = ctx.location(pipeline["id"])
        for task in pipeline["tasks"]:
            task["location"] = ctx.location(task["id"])
    tools = None if params.tools is None else set(params.tools)
    listed = [r for r in readers if r["tool"] in PIPELINE_READERS]
    return {"readers": [r for r in listed if tools is None or r["tool"] in tools], **view}


@_batched
def consumers(
    ctx: GraphContext, params: protocol.ConsumersParams, readers: list[dict[str, Any]]
) -> dict[str, Any]:
    """What reads some nodes directly, how, and where to open it (protocol 2). With each reader
    of consumers and how far it has got: one still reading, or that failed, has not said what
    reads the nodes, so the view must not say nothing does (LP-vd1)."""
    for ref in params.nodes:
        if ref not in ctx.graph.nodes:
            raise unknown_node(ref)
    view = consumers_view(ctx.graph, params.nodes)
    for consumer in view["consumers"]:
        consumer["location"] = ctx.location(consumer["id"])
    return {"readers": [r for r in readers if r["tool"] in CONSUMER_READERS], **view}


def changed_files(
    project: DbtProject, params: protocol.ReviewParams, workspace: Path | None = None
) -> tuple[list[ChangedFile], int]:
    """The review's files relative to the project, a file beside it in ``workspace`` with
    ``../`` (U3), and how many are outside the workspace."""
    files: list[ChangedFile] = []
    outside = 0
    for file in params.changed_files:
        relative = _relative(project, workspace, file.uri)
        if relative is None:
            outside += 1
            continue
        previous = _relative(project, workspace, file.previous_uri) if file.previous_uri else None
        files.append(ChangedFile(relative, FileStatus(file.status), previous))
    return files, outside


def _relative(project: DbtProject, workspace: Path | None, uri: str) -> str | None:
    path = to_fs_path(uri)  # None for anything that is not a file
    return relative_to_project(Path(path), project.root, workspace) if path else None


@_batched
def review(
    ctx: GraphContext,
    params: protocol.ReviewParams,
    files: list[ChangedFile],
    outside_workspace: int,
    baseline: ManifestBaseline | None,
    column_stage: str,
) -> dict[str, Any]:
    """The Change Impact Review (design section 8): the core's, plus where to open each node."""
    computing = ctx.columns_computing()
    if computing:
        ctx.on_demand.start_request()
    result = review_changes(
        ctx.graph,
        files,
        ctx.project,
        baseline=baseline,
        base=BaseRef(params.baseline.ref, params.baseline.commit),
        outside_workspace=outside_workspace,
        column_lineage=ctx.on_demand.status if computing else None,
        column_stage=column_stage,
    )
    locations = {}
    for entry in (*result["changedNodes"], *result["impacted"], *result["upstream"]):
        if entry["id"] in ctx.graph.nodes:  # a node only the baseline has is nowhere to open
            location = ctx.location(entry["id"])
            if location is not None:
                locations[entry["id"]] = location
    return {**result, "locations": locations}
