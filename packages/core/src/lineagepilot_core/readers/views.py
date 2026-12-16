"""Pipelines, consumers and readers, for any tool: protocol 2's views (task 7.5).

Plain JSON in the shapes of the protocol's ``PipelinesResult``, ``ConsumersResult`` and
``ReaderSummary``, apart from each pipeline's, task's and consumer's ``location``, which the
language server fills in. ``readers.airflow.view`` keeps protocol 1's Airflow view.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from lineagepilot_core.graph.ids import split_column_id
from lineagepilot_core.graph.model import (
    PIPELINE_KINDS,
    Confidence,
    Edge,
    EdgeKind,
    MetadataGraph,
    Node,
    NodeKind,
)
from lineagepilot_core.readers.common.summary import clip
from lineagepilot_core.readers.registry import READERS

_STRENGTH = (Confidence.DECLARED, Confidence.INFERRED, Confidence.HEURISTIC)
# What a task does to a dbt node: runs it, or writes the table a source reads
# What puts a task in the Pipelines view: what it runs, loads, or reads, as a Dagster asset that
# is not dbt's reads a dbt node (D-b, task 8.7)
_TASK_EDGES = (EdgeKind.ORCHESTRATES, EdgeKind.LOADS, EdgeKind.CONSUMES)


def reader_summaries(graph: MetadataGraph, kinds: Iterable[NodeKind]) -> list[dict[str, Any]]:
    """What each reader that adds nodes of these kinds read into ``graph``, by tool.

    A reader is listed once it has read into ``graph``, or been marked not analysed there: the
    server and the CLI mark every reader they do not link, so a graph built without the readers,
    as in a test, does not put a "not analysed" in its review (LP-kex)."""
    wanted = frozenset(kinds)
    return [
        READERS[tool].summary_json(graph)
        for tool in sorted(READERS)
        if READERS[tool].kinds & wanted and tool in graph.readers
    ]


# Pipelines


def pipelines_view(
    graph: MetadataGraph, nodes: Iterable[str] | None = None, tools: Iterable[str] | None = None
) -> dict[str, Any]:
    """Every pipeline and task, or with ``nodes`` only those that run or load one of them directly;
    with ``tools``, only those tools' (the Pipelines view)."""
    wanted = None if nodes is None else set(nodes)
    allowed = None if tools is None else set(tools)
    pipelines: dict[str, dict[str, Any]] = {}
    for node in sorted(_pipeline_nodes(graph, allowed), key=lambda n: n.id):
        touching = [
            (e, _about(graph, e))
            for e in graph.out_edges(node.id, _TASK_EDGES)
            if not _in_a_pipeline(graph, e.downstream)
        ]
        if wanted is not None:
            touching = [(e, [n for n in about if n in wanted]) for e, about in touching]
            touching = [(e, about) for e, about in touching if about]
            if not touching:
                continue
        pipeline_id = pipeline_of(node)
        pipeline = pipelines.setdefault(pipeline_id, _pipeline_json(graph, pipeline_id, node))
        if node.kind is NodeKind.TASK or touching:
            pipeline["tasks"].append(_task_json(node, touching))
    origins = frozenset(
        origin
        for tool, reader in READERS.items()
        if reader.kinds & PIPELINE_KINDS and (allowed is None or tool in allowed)
        for origin in reader.origins
    )
    unknowns = sorted(
        (
            {
                "subject": clip(u.subject),
                "reference": clip(u.reference),
                "reason": clip(u.reason),
            }
            for u in graph.unresolved
            if u.evidence.origin in origins
        ),
        key=lambda u: (u["subject"], u["reference"], u["reason"]),
    )
    return {"pipelines": [pipelines[p] for p in sorted(pipelines)], "unknowns": unknowns}


def _in_a_pipeline(graph: MetadataGraph, node_id: str) -> bool:
    """Whether what a task reads is another task's, as a pipeline's dataset reads another of its
    datasets (task 10.6): that is the pipeline's own order, not what the task has to do with dbt."""
    node = graph.nodes.get(node_id)
    return node is not None and node.kind in PIPELINE_KINDS


def _about(graph: MetadataGraph, edge: Edge) -> list[str]:
    """The nodes a task's edge is about: what it runs, loads or reads. A load into a physical
    table is about the sources that read the table, as traversal follows it (LP-4mz, the final
    phases' U5); a table no source reads is about itself."""
    if edge.kind is EdgeKind.LOADS:
        target = graph.nodes.get(edge.downstream)
        if target is not None and target.kind is NodeKind.RELATION:
            sources = [
                n.id for n in graph.logical_nodes_for(target.id) if n.kind is NodeKind.SOURCE
            ]
            if sources:
                return sources
    return [edge.downstream]


def _pipeline_nodes(graph: MetadataGraph, tools: set[str] | None) -> list[Node]:
    return [
        n
        for n in graph.nodes.values()
        if n.kind in PIPELINE_KINDS and n.tool is not None and (tools is None or n.tool in tools)
    ]


def pipeline_of(node: Node) -> str:
    """The pipeline a task is in: ``<tool>:`` and its ``pipeline`` property, or an Airflow task's
    ``dag``. Never a split of the task's ID, whose names may hold dots (D-s, LP-96p): a task with
    neither is a pipeline of its own. The review reads a row's cron from it too (LP-1wo)."""
    if node.kind is NodeKind.PIPELINE:
        return node.id
    name = node.properties.get("pipeline") or node.properties.get("dag")
    return f"{node.tool}:{name}" if isinstance(name, str) and name else node.id


def pull_request_pipeline(graph: MetadataGraph, node: Node) -> str | None:
    """The pipeline a pipeline or task is in, when that runs on pull requests only: it checks a
    change rather than runs in production (design D-p). None for any other."""
    pipeline = graph.nodes.get(pipeline_of(node))
    if pipeline is None or pipeline.properties.get("pull_request_only") is not True:
        return None
    return pipeline.id


def _pipeline_json(graph: MetadataGraph, pipeline_id: str, member: Node) -> dict[str, Any]:
    node = graph.nodes.get(pipeline_id)
    pipeline = {
        "id": pipeline_id,
        "tool": member.tool,
        "subkind": node.subkind if node else None,
        "name": clip(node.name if node else pipeline_id.partition(":")[2]),
        "owner": clip(node.owner) if node else None,
        "location": None,
        "tasks": [],
    }
    if node is not None and pull_request_pipeline(graph, node) is not None:
        pipeline["pullRequestOnly"] = True  # optional, and sent only then
    return pipeline


def _task_json(node: Node, touching: list[tuple[Edge, list[str]]]) -> dict[str, Any]:
    tasks = node.properties.get("tasks", {})
    edges = [e for e, _ in touching]
    targets = sorted(n for _, about in touching for n in about)
    derived = sorted({t for target in targets for t in tasks.get(target, ())})
    return {
        "id": node.id,
        "kind": node.kind_name,
        "tool": node.tool,
        "subkind": node.subkind,
        "name": clip(node.name),
        "operator": clip(node.properties.get("operator")),
        "owner": clip(node.owner),
        "how": sorted({clip(e.transformation) for e in edges if e.transformation}),
        "nodes": targets,
        "derivedTasks": [clip(t) for t in derived],
        "confidence": _weakest(edges),
        "origins": sorted({ev.origin.value for e in edges for ev in e.evidence})[:5],
        "notes": [clip(n) for n in node.properties.get("notes", ())],
        "location": None,
    }


def _weakest(edges: list[Edge]) -> str | None:
    confidences = [e.confidence for e in edges]
    return max(confidences, key=_STRENGTH.index).value if confidences else None


# Consumers


def consumers_view(graph: MetadataGraph, nodes: Iterable[str]) -> dict[str, Any]:
    """What reads each of ``nodes`` directly, and how: the whole node, or which of its columns
    (the Consumers view). Through a view to an explore is the graph's job, not this one's. A
    consumer's fields that read its own, as a LookML view's or a TMDL table's can, are not
    something that reads it (U3)."""
    reads: dict[str, dict[str, dict[str, Any]]] = {}

    def read(consumer: str, node_id: str, edge: Edge, column: str | None) -> None:
        # Only consumers: a task that reads a node, such as a Dagster asset, is in the Pipelines
        # view, under its pipeline (D-b)
        if consumer == node_id or graph.nodes[consumer].kind is not NodeKind.CONSUMER:
            return
        entry = reads.setdefault(consumer, {}).setdefault(node_id, {"columns": set(), "edges": []})
        entry["edges"].append(edge)
        if column is not None:
            entry["columns"].add(column)

    for node_id in dict.fromkeys(nodes):
        for edge in graph.in_edges(node_id, (EdgeKind.CONSUMES,)):
            if edge.upstream in graph.nodes:
                read(edge.upstream, node_id, edge, None)
        for column in graph.columns_of(node_id):
            for edge in graph.in_edges(column.id, (EdgeKind.CONSUMES,)):
                owner = (
                    graph.columns[edge.upstream].node_id if edge.upstream in graph.columns else None
                )
                consumer = owner or edge.upstream
                if consumer in graph.nodes:
                    read(consumer, node_id, edge, split_column_id(column.id)[1])
    consumers = []
    for consumer_id in sorted(reads):
        node = graph.nodes[consumer_id]
        consumers.append(
            {
                "id": node.id,
                "tool": node.tool or node.kind_name,
                "subkind": node.subkind,
                "name": clip(node.name),
                "owner": clip(node.owner),
                "location": None,
                "reads": [
                    _read_json(node_id, entry)
                    for node_id, entry in sorted(reads[consumer_id].items())
                ],
            }
        )
    return {"consumers": consumers}


def _read_json(node_id: str, entry: dict[str, Any]) -> dict[str, Any]:
    edges: list[Edge] = entry["edges"]
    strongest = min((e.confidence for e in edges), key=_STRENGTH.index)
    return {
        "node": node_id,
        "columns": sorted(clip(c) or "" for c in entry["columns"]),
        "confidence": strongest.value,
        "origins": sorted({ev.origin.value for e in edges for ev in e.evidence})[:5],
    }
