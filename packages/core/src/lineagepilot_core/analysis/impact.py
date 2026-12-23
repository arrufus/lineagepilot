"""Downstream impact of changing nodes or columns (design section 8, step 4; task 1.4).

From a changed column, impact follows ``derives`` edges wherever a downstream model's
column lineage is known (``resolved`` or ``partial``). Where it is not (``unknown``, or
not computed yet), the whole downstream model is impacted at model level, marked
``inferred``, and everything below it too. Exposures, and every tool's pipelines and tasks, have
no columns, so they are impacted when any column of a node they use or run is.

A consumer whose reads are known column by column (``graph.consumer_lineage``: the semantic
layer, task 7.8) is impacted as a model with known column lineage is: through the ``consumes``
edges of its columns, such as a semantic model's measure, or through the columns it reads itself,
as a metric reads a measure. What reads such a node uses the whole of it. A consumer's column that
reads a node whole, as a Looker field whose SQL cannot be read does (task 9.4), is impacted by a
change to any column of that node, and the consumer's other columns are not.

From a changed node, impact is model level throughout.

What a task loads is impacted only when the task is: a changed task, or one that reads what changed.
A task that runs a changed model, or runs after one, writes nothing the model made, so what it
loads is not reached through it (``traversal.closes``, LP-5d3).

A pipeline that runs on pull requests only, as a GitHub Actions workflow can, checks a change
rather than runs in production: it is counted, and neither it nor its tasks are impacted nodes
(``Impact.checks``, design D-p).

Each impacted node carries a confidence: the strongest, over the paths that reach it, of
the weakest evidence on the path. Model-level fallback steps count as ``inferred`` at
best. The unknowns met on the way (unresolved references, and models whose column
lineage is unknown) are listed with the result, never dropped.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Container, Iterable
from dataclasses import dataclass, field

from lineagepilot_core.analysis.traversal import (
    Direction,
    Granularity,
    Step,
    closes,
    column_readers,
    needs_open,
    steps,
)
from lineagepilot_core.graph.ids import split_column_id
from lineagepilot_core.graph.model import (
    CONFIDENCE_ORDER,
    CONFIDENCE_RANK,
    PIPELINE_KINDS,
    ColumnLineageStatus,
    Confidence,
    Edge,
    EdgeKind,
    LineageState,
    MetadataGraph,
    NodeKind,
    Unresolved,
    kind_name,
    strongest,
)
from lineagepilot_core.readers.registry import PIPELINE_ORIGINS
from lineagepilot_core.readers.tools import count_key, tool_of_id
from lineagepilot_core.readers.views import pull_request_pipeline

# Each level's place in the one order, the strongest 0: looked up, not searched for (LP-6ny)
_RANK = CONFIDENCE_RANK
_INFERRED = _RANK[Confidence.INFERRED]
_SQL_KINDS = frozenset({NodeKind.MODEL, NodeKind.SNAPSHOT})


@dataclass(slots=True)
class ImpactedNode:
    id: str
    kind: NodeKind
    depth: int
    # "column" if only reached through column lineage, "model" if reached at model level
    granularity: Granularity
    confidence: Confidence
    # Impacted columns of this node (column granularity), sorted
    columns: list[str] = field(default_factory=list)
    # Why a model-level fallback was used, when it was
    reason: str | None = None
    # (from ref, step) pairs that reached this node or its columns
    via: list[tuple[str, Step]] = field(default_factory=list)
    tool: str | None = None  # for a pipeline, task or consumer
    subkind: str | None = None  # what its tool calls it
    # The columns of other nodes it was reached through, when it reads them itself, as a metric
    # reads a measure (column granularity). Sorted.
    reads: list[str] = field(default_factory=list)

    @property
    def kind_name(self) -> str:
        """The kind as it is written out (``kind_name``)."""
        return kind_name(self.kind, self.tool)


@dataclass
class Checks:
    """The pipelines that run on pull requests only, by ID (design D-p): those that run something
    impacted, and those with an unknown, which may. Counted where people read of an impact, never
    listed, so one with both is in the first alone."""

    runs: set[str] = field(default_factory=set)
    may_run: set[str] = field(default_factory=set)

    def __or__(self, other: Checks) -> Checks:
        runs = self.runs | other.runs
        return Checks(runs, (self.may_run | other.may_run) - runs)

    def __bool__(self) -> bool:
        return bool(self.runs or self.may_run)

    def of(self, tool: str) -> Checks:
        """One tool's."""
        return Checks(
            *({p for p in ids if tool_of_id(p) == tool} for ids in (self.runs, self.may_run))
        )

    def to_json(self) -> dict[str, int]:
        """The protocol's ``PullRequestOnly``."""
        return {"runs": len(self.runs), "mayRun": len(self.may_run)}


@dataclass
class Impact:
    targets: tuple[str, ...]
    nodes: dict[str, ImpactedNode] = field(default_factory=dict)
    # Unresolved records on the targets and on everything impacted
    unknowns: list[Unresolved] = field(default_factory=list)
    truncated: bool = False
    # What runs on pull requests only, which is not in ``nodes``, nor are its unknowns listed
    checks: Checks = field(default_factory=Checks)

    def counts(self) -> dict[str, int]:
        """Impacted nodes per kind, for the protocol's impact result and the CLI."""
        counts: dict[str, int] = {}
        for node in self.nodes.values():
            counts[node.kind_name] = counts.get(node.kind_name, 0) + 1
        return dict(sorted(counts.items()))

    def counts_by_tool(self, skip: Container[str] = ()) -> dict[tuple[str, str | None], int]:
        """Impacted nodes per kind and tool, the tool None for dbt's own (CodeLens says
        ``3 tasks (Airflow 2, Dagster 1)``). The semantic layer's by what each is: ``4 metrics``.
        Not the nodes in ``skip``: the exposures counted as the dashboard they name (LP-4fe)."""
        counts: dict[tuple[str, str | None], int] = {}
        for node in self.nodes.values():
            if node.id in skip:
                continue
            key = count_key(node.kind_name, node.tool, node.subkind)
            counts[key] = counts.get(key, 0) + 1
        return dict(sorted(counts.items(), key=lambda item: (item[0][0], item[0][1] or "")))


@dataclass(slots=True)
class _Hit:
    depth: int
    fallback: str | None = None  # the fallback reason, for model-level hits from a column
    via: list[tuple[str, Step, bool]] = field(default_factory=list)  # (from, step, fallback)
    # Reached only by paths through control flow, which take no ``loads`` (traversal.closes)
    closed: bool = False


def impact(
    graph: MetadataGraph,
    targets: Iterable[str],
    max_depth: int | None = None,
    column_lineage: Callable[[str], ColumnLineageStatus | None] | None = None,
    *,
    unknowns: bool = True,
) -> Impact:
    """Everything downstream of the changed ``targets`` (node IDs or column IDs).

    Args:
        max_depth: stop after this many steps; ``truncated`` says if anything was cut
        column_lineage: returns a model's column-lineage status, computing it if needed.
            Defaults to ``graph.column_lineage.get``, so models not yet computed fall
            back to model level.
        unknowns: list the unknowns met (``Impact.unknowns``), with the pipelines on pull
            requests only that they may run (``Checks.may_run``). Without them, only the nodes:
            every unknown from a reader of pipelines is listed in every impact, so a CodeLens,
            which counts an impact for each node of a file, would list them all for each
            (LP-y3w).
    """
    targets = tuple(dict.fromkeys(targets))
    for ref in targets:
        if ref not in graph.nodes and ref not in graph.columns:
            raise KeyError(f"unknown node or column: {ref}")
    status_of = column_lineage or graph.column_lineage.get
    is_target = frozenset(targets)

    hits: dict[str, _Hit] = {ref: _Hit(0) for ref in targets}
    truncated = False
    checks: set[str] = set()
    # Each ref, with its depth on its path and whether the path is closed. A ref reached first by
    # a closed path is expanded again if an open one reaches it, as ``traverse`` does (LP-5d3).
    queue: deque[tuple[str, int, bool]] = deque((ref, 0, False) for ref in targets)
    expanded: dict[str, bool] = {}

    while queue:
        ref, at, shut = queue.popleft()
        depth = at + 1
        again = not shut and expanded.get(ref, False)
        expanded[ref] = shut
        # Each step from ref, with its fallback reason, visited once they are all known
        moves: list[tuple[Step, str | None]] = []
        if ref in graph.columns:
            node_id, _ = split_column_id(ref)
            model_steps = sorted(
                steps(graph, node_id, Direction.DOWNSTREAM, Granularity.MODEL), key=_order
            )
            # Ask first: a status callable may compute a model's column lineage on demand,
            # adding the derives edges that the column steps below follow
            statuses = {
                s.ref: status_of(s.ref)
                for s in model_steps
                if graph.nodes[s.ref].kind in _SQL_KINDS
            }
            column_steps = sorted(
                steps(graph, ref, Direction.DOWNSTREAM, Granularity.COLUMN), key=_order
            )
            moves += ((step, None) for step in column_steps)
            moves += ((step, None) for step in sorted(column_readers(graph, ref), key=_order))
            # A column that reads this node whole, as a Looker field whose SQL cannot be read
            # (task 9.4), is reached by a change to any column of it
            for edge in sorted(
                graph.in_edges(node_id, (EdgeKind.CONSUMES,)), key=lambda e: e.upstream
            ):
                if edge.upstream in graph.columns:
                    moves.append((Step(edge.upstream, (edge,)), "reads the whole node"))
            reached_by_column = {split_column_id(s.ref)[0] for s in column_steps}
            for step in model_steps:
                downstream = graph.nodes[step.ref]
                if downstream.kind in _SQL_KINDS:
                    status = statuses[step.ref]
                    if status and status.state is not LineageState.UNKNOWN:
                        continue  # its derives edges say exactly which columns are hit
                    reason = (
                        f"column lineage unknown: {status.reason}"
                        if status
                        else "column lineage not computed"
                    )
                    moves.append((step, reason))
                elif downstream.kind is NodeKind.SOURCE:
                    if step.ref not in reached_by_column:
                        moves.append((step, "the source does not list this column"))
                elif (reads := graph.consumer_lineage.get(step.ref)) is not None:
                    if reads.state is not LineageState.UNKNOWN:
                        continue  # its consumes edges say exactly which columns it reads
                    moves.append((step, f"column lineage unknown: {reads.reason}"))
                else:  # exposures, tasks and the like use the whole node
                    moves.append((step, "uses the whole node"))
        else:
            # What reads a consumer that a column reached, such as a saved query reading a
            # metric, uses the whole of it
            whole = (
                "uses the whole node"
                if graph.nodes[ref].kind is NodeKind.CONSUMER
                and any(origin in graph.columns for origin, _, _ in hits[ref].via)
                else None
            )
            onwards = list(steps(graph, ref, Direction.DOWNSTREAM, Granularity.MODEL))
            if not onwards:
                continue  # most of what a review reaches: a task, or a chart
            if len(onwards) > 1:
                onwards.sort(key=_order)
            moves = [(step, whole) for step in onwards]
        for step, fallback in moves:
            barred = needs_open(step, Direction.DOWNSTREAM)
            if shut and barred:
                continue
            onward = shut or closes(step, Direction.DOWNSTREAM)
            target = step.ref
            hit = hits.get(target)
            if hit is not None:
                # On a second, open, expansion, a step not barred was taken on the first
                if target not in is_target and (barred or not again):
                    hit.via.append((ref, step, fallback is not None))
                if hit.closed and not onward:
                    hit.closed = False
                    queue.append((target, depth, False))
                continue
            if max_depth is not None and depth > max_depth:
                truncated = True
                continue
            reached = graph.nodes.get(target)
            if reached is not None and reached.kind in PIPELINE_KINDS:
                check = pull_request_pipeline(graph, reached)
                if check is not None:
                    checks.add(check)
                    continue
            hits[target] = _Hit(depth, fallback, [(ref, step, fallback is not None)], onward)
            queue.append((target, depth, onward))

    result = Impact(targets, truncated=truncated, checks=Checks(checks))
    confidence = _confidences(hits, is_target)
    _collect(graph, hits, is_target, confidence, result)
    if unknowns:
        _unknowns(graph, hits, result)
    return result


def _order(step: Step) -> tuple[str, EdgeKind]:
    # An edge kind is a str, and sorts as its value does
    return (step.ref, step.edges[0].kind)


def _step_rank(edges: tuple[Edge, ...], fallback: bool) -> int:
    """A step's confidence, as its rank in ``CONFIDENCE_ORDER``: its weakest edge's, and
    ``inferred`` at best for a model-level fallback."""
    if len(edges) == 1:
        rank = _RANK[edges[0].confidence]
    else:
        rank = max(_RANK[e.confidence] for e in edges)
    return max(rank, _INFERRED) if fallback else rank


def _confidences(hits: dict[str, _Hit], is_target: frozenset[str]) -> dict[str, Confidence]:
    """Strongest-weakest path confidence: for each ref, the strongest over the paths that reach
    it of the weakest step on the path. Found as Dijkstra's algorithm finds shortest paths, with
    the levels for distances: refs are taken strongest level first, a path's level only
    weakens along it, so a ref taken at a level has its own. Each step's level is worked out
    once, and a ref is taken again only if a stronger path reaches it (LP-6ny)."""
    onward: dict[str, list[tuple[str, int]]] = {}
    for ref, hit in hits.items():
        if ref not in is_target:
            for origin, step, fallback in hit.via:
                onward.setdefault(origin, []).append((ref, _step_rank(step.edges, fallback)))
    rank = dict.fromkeys(is_target, 0)
    levels: list[list[str]] = [list(is_target), *([] for _ in CONFIDENCE_ORDER[1:])]
    for level, taken in enumerate(levels):
        for origin in taken:  # a ref put at this level meanwhile is taken in this loop too
            if rank[origin] != level:
                continue  # taken already, at a stronger level
            for ref, step in onward.get(origin, ()):
                candidate = level if level > step else step  # the weaker
                current = rank.get(ref)
                if current is None or candidate < current:
                    rank[ref] = candidate
                    levels[candidate].append(ref)
    return {ref: CONFIDENCE_ORDER[n] for ref, n in rank.items()}


def _collect(
    graph: MetadataGraph,
    hits: dict[str, _Hit],
    is_target: frozenset[str],
    confidence: dict[str, Confidence],
    result: Impact,
) -> None:
    """Group hits by node; a node's columns and model-level hits become one entry."""
    changed_nodes = {split_column_id(t)[0] if t in graph.columns else t for t in is_target}
    for ref, hit in sorted(hits.items(), key=lambda item: (item[1].depth, item[0])):
        if ref in is_target:
            continue
        is_column = ref in graph.columns
        node_id = split_column_id(ref)[0] if is_column else ref
        if node_id in changed_nodes and is_column:
            continue  # another column of a changed node; the node is a target, not impacted
        reads = [] if is_column else _read_columns(graph, hit)
        by_column = is_column or bool(reads)
        entry = result.nodes.get(node_id)
        if entry is None:
            node = graph.nodes[node_id]
            entry = ImpactedNode(
                id=node_id,
                kind=node.kind,
                depth=hit.depth,
                granularity=Granularity.COLUMN if by_column else Granularity.MODEL,
                confidence=confidence[ref],
                tool=node.tool,
                subkind=node.subkind,
            )
            result.nodes[node_id] = entry
        else:
            entry.depth = min(entry.depth, hit.depth)
            entry.confidence = strongest(entry.confidence, confidence[ref])
            if not by_column:
                entry.granularity = Granularity.MODEL
        if is_column:
            entry.columns.append(ref)
        elif hit.fallback and entry.reason is None:
            entry.reason = hit.fallback
        if reads:
            entry.reads.extend(reads)
        entry.via.extend([(origin, step) for origin, step, _ in hit.via])
    for entry in result.nodes.values():
        if len(entry.columns) > 1:
            entry.columns.sort()
        if len(entry.reads) > 1:
            entry.reads.sort()


def _read_columns(graph: MetadataGraph, hit: _Hit) -> list[str]:
    """The columns a node was reached through, if it was reached only by reading columns itself,
    as a metric reads a measure; otherwise nothing, and it is reached at model level."""
    reads = [
        origin
        for origin, step, fallback in hit.via
        if origin in graph.columns and not fallback and step.edges[0].kind is EdgeKind.CONSUMES
    ]
    return reads if len(reads) == len(hit.via) else []


def _unknowns(graph: MetadataGraph, hits: dict[str, _Hit], result: Impact) -> None:
    """Unresolved records on any target or impacted node, or on any of their columns.

    An unresolved reference on a column of an impacted model may hide more impact, so it
    is listed even when that column was not reached. So is every unknown from a reader of
    pipelines (``PIPELINE_ORIGINS``), such as the DAG files and the Dagster definitions: a task or
    job whose selection cannot be read may run any of these nodes (task 8.9). A reader can widen
    where one is listed (``graph.unknown_scope``): a Looker view whose table cannot be read may
    read any of them (task 9.3).

    One of a pipeline that runs on pull requests only is counted (``Checks.may_run``), unless the
    change is to its own task (D-p).
    """
    nodes = {r.partition("#")[0] for r in hits}
    scopes = graph.unknown_scope

    def listed(u: Unresolved) -> bool:
        if u.subject.partition("#")[0] in nodes or u.evidence.origin in PIPELINE_ORIGINS:
            return True
        if u not in scopes:
            return False
        scope = scopes[u]
        return scope is None or not scope.isdisjoint(nodes)

    found = []
    for u in graph.unresolved:
        if not listed(u):
            continue
        node = graph.nodes.get(u.subject.partition("#")[0])
        if node is not None and node.kind in PIPELINE_KINDS and node.id not in hits:
            check = pull_request_pipeline(graph, node)
            if check is not None:
                result.checks.may_run.add(check)
                continue
        found.append(u)
    result.checks.may_run -= result.checks.runs
    result.unknowns = sorted(found, key=lambda u: (u.subject, u.reference, u.reason))
