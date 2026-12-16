"""Upstream and downstream traversal at model and column level (task 1.4).

A step from one node or column to the next is one edge, or two at a physical table: a
dbt source reads the table that a model, seed or snapshot builds, and both have a
``materialises`` edge into it. So a source is downstream of its table's builders, and
the junction counts as one step. Physical relations are never reported as reached.

Downstream of a dbt node also includes the tasks that run it (``orchestrates`` edges point
from the task to the node), and downstream of a task the tasks that run after it. Upstream of
a task are the nodes it runs and the tasks it waits for.

Downstream of a node or column are the consumers that read it (``consumes`` edges point from
the consumer to what it reads, as ``orchestrates`` edges do), and downstream of a part what it
is part of (``part_of``): a field's view, a view's explore. Consumers are leaves as far as dbt
is concerned. A node that reads a column itself, as a metric reads a measure, has a ``consumes``
edge to the column's node too: model-level traversal follows that, column-level traversal stays
column to column, and impact follows ``column_readers``.

Downstream of a task is what it loads (``loads``); a task that loads a physical table reaches the
sources that read it, through the table, as one step. Data does not flow along control flow
(``orchestrates``, ``task_depends_on``): a task that runs a model, or runs after a task that does,
writes nothing the model made. So a path that has taken a step of control flow is closed, and
takes no ``loads`` step after it, downstream; upstream, a path that has come through what a task
loads takes no step of control flow after it (``closes``, ``needs_open``, LP-5d3). A task reached
through what it reads, such as a Dagster asset that reads a model, or a changed task itself, loads
what it loads.

Traversal is breadth first, keeps the smallest depth for each node, and visits each node
once, or twice when a closed path reaches it before an open one, so cycles (impossible in a dbt
DAG, possible in a crafted manifest or among tasks) cannot make it loop.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from enum import Enum

from lineagepilot_core.graph.ids import split_column_id
from lineagepilot_core.graph.model import (
    Edge,
    EdgeKind,
    MetadataGraph,
    NodeKind,
)


class Direction(str, Enum):
    UPSTREAM = "upstream"
    DOWNSTREAM = "downstream"


class Granularity(str, Enum):
    MODEL = "model"
    COLUMN = "column"


@dataclass(frozen=True, slots=True)
class Step:
    """One step to ``ref``, over one edge or, through a physical table, two."""

    ref: str
    edges: tuple[Edge, ...]


@dataclass(slots=True)
class Reached:
    ref: str
    depth: int
    # Every step into this ref from another reached ref, from any depth
    via: list[tuple[str, Step]] = field(default_factory=list)


@dataclass
class Traversal:
    start: tuple[str, ...]
    direction: Direction
    granularity: Granularity
    # Reached refs in breadth-first order, the start refs first at depth 0
    reached: dict[str, Reached] = field(default_factory=dict)
    # True if a depth or size cap stopped the traversal before it was complete
    truncated: bool = False

    def at_depth(self, depth: int) -> list[str]:
        return [r.ref for r in self.reached.values() if r.depth == depth]

    def found(self) -> list[str]:
        """Everything reached except the start refs."""
        starts = set(self.start)
        return [ref for ref in self.reached if ref not in starts]


def steps(
    graph: MetadataGraph, ref: str, direction: Direction, granularity: Granularity
) -> Iterator[Step]:
    """The next steps from a node (model granularity) or a column (column granularity)."""
    each = _column_steps if granularity is Granularity.COLUMN else _node_steps
    return each(graph, ref, direction)


# The kinds a step follows, as sets made once: a review traverses thousands of nodes
_DEPENDS_ON = frozenset({EdgeKind.DEPENDS_ON})
_RUNS_OR_READS = frozenset({EdgeKind.ORCHESTRATES, EdgeKind.CONSUMES})
_AFTER_OR_PART_OF = frozenset({EdgeKind.TASK_DEPENDS_ON, EdgeKind.PART_OF})
_LOADS = frozenset({EdgeKind.LOADS})
_MATERIALISES = frozenset({EdgeKind.MATERIALISES})


# Control flow: a task runs a dbt node, or after another task. No data flows along it.
_CONTROL = frozenset({EdgeKind.ORCHESTRATES, EdgeKind.TASK_DEPENDS_ON})


def closes(step: Step, direction: Direction) -> bool:
    """Whether a path is closed once it takes ``step``: downstream, a step of control flow;
    upstream, a step to a task from what it loads (LP-5d3)."""
    if direction is Direction.DOWNSTREAM:
        return step.edges[0].kind in _CONTROL
    return loads_step(step)


def needs_open(step: Step, direction: Direction) -> bool:
    """Whether only a path that is not closed takes ``step``: downstream, a step to what a task
    loads; upstream, a step of control flow (LP-5d3)."""
    if direction is Direction.DOWNSTREAM:
        return loads_step(step)
    return step.edges[0].kind in _CONTROL


def loads_step(step: Step) -> bool:
    """Whether a step is over what a task loads: one edge, or two through a physical table, the
    ``loads`` edge at the task's end."""
    return step.edges[0].kind is EdgeKind.LOADS or step.edges[-1].kind is EdgeKind.LOADS


def _node_steps(graph: MetadataGraph, node_id: str, direction: Direction) -> Iterator[Step]:
    if direction is Direction.DOWNSTREAM:
        leaving = graph.out_edges(node_id)  # read once: most nodes of a review have none
        for edge in leaving:
            if edge.kind is EdgeKind.DEPENDS_ON:
                yield Step(edge.downstream, (edge,))
        for reader, edges in _junction(graph, node_id, direction):
            yield Step(reader, edges)
        for edge in graph.in_edges(node_id, _RUNS_OR_READS):
            if edge.upstream in graph.nodes:
                yield Step(edge.upstream, (edge,))
        for edge in leaving:
            if edge.kind in _AFTER_OR_PART_OF:
                yield Step(edge.downstream, (edge,))
        for edge in leaving:
            if edge.kind is EdgeKind.LOADS:
                yield from _loads(graph, edge)
    else:
        for edge in graph.in_edges(node_id, _DEPENDS_ON):
            yield Step(edge.upstream, (edge,))
        for builder, edges in _junction(graph, node_id, direction):
            yield Step(builder, edges)
        for edge in graph.out_edges(node_id, _RUNS_OR_READS):
            if edge.downstream in graph.nodes:  # not a column a metric reads itself
                yield Step(edge.downstream, (edge,))
        for edge in graph.in_edges(node_id, _AFTER_OR_PART_OF):
            yield Step(edge.upstream, (edge,))
        yield from _loaded_by(graph, node_id)


def _loads(graph: MetadataGraph, edge: Edge) -> Iterator[Step]:
    """What a task loads, by a ``loads`` edge of its: a source, or through a physical table the
    sources that read it."""
    target = graph.nodes.get(edge.downstream)
    if target is None or target.kind is not NodeKind.RELATION:
        yield Step(edge.downstream, (edge,))
        return
    for read in graph.in_edges(target.id, _MATERIALISES):
        if graph.nodes[read.upstream].kind is NodeKind.SOURCE:
            yield Step(read.upstream, (edge, read))


def _loaded_by(graph: MetadataGraph, node_id: str) -> Iterator[Step]:
    """The tasks that load a node, or a source's physical table."""
    for edge in graph.in_edges(node_id, _LOADS):
        yield Step(edge.upstream, (edge,))
    node = graph.nodes.get(node_id)
    if node is None or node.kind is not NodeKind.SOURCE or node.relation_id is None:
        return
    own = graph.edge(EdgeKind.MATERIALISES, node_id, node.relation_id)
    for edge in graph.in_edges(node.relation_id, _LOADS):
        yield Step(edge.upstream, (own, edge) if own else (edge,))


def _column_steps(graph: MetadataGraph, column: str, direction: Direction) -> Iterator[Step]:
    if direction is Direction.DOWNSTREAM:
        for edge in graph.out_edges(column, (EdgeKind.DERIVES,)):
            yield Step(edge.downstream, (edge,))
        # Column to column only: a consumer that reads the whole node is reached at its level
        for edge in graph.in_edges(column, (EdgeKind.CONSUMES,)):
            if edge.upstream in graph.columns:
                yield Step(edge.upstream, (edge,))
    else:
        for edge in graph.in_edges(column, (EdgeKind.DERIVES,)):
            yield Step(edge.upstream, (edge,))
        for edge in graph.out_edges(column, (EdgeKind.CONSUMES,)):
            if edge.downstream in graph.columns:
                yield Step(edge.downstream, (edge,))
    node_id, name = split_column_id(column)
    for other, edges in _junction(graph, node_id, direction):
        twin = f"{other}#{name}"  # the column ID is already folded to the adapter's rules
        if twin in graph.columns:
            yield Step(twin, edges)


def column_readers(graph: MetadataGraph, column: str) -> Iterator[Step]:
    """The nodes that read a column themselves, not through a column of their own: a metric
    reading a measure, a saved query grouping by a dimension."""
    for edge in graph.in_edges(column, (EdgeKind.CONSUMES,)):
        if edge.upstream in graph.nodes:
            yield Step(edge.upstream, (edge,))


def _junction(
    graph: MetadataGraph, node_id: str, direction: Direction
) -> Iterator[tuple[str, tuple[Edge, ...]]]:
    """Across a physical table: builders to the sources that read it, or back."""
    node = graph.nodes.get(node_id)
    if node is None or node.relation_id is None:
        return
    is_source = node.kind is NodeKind.SOURCE
    if direction is Direction.DOWNSTREAM and is_source:
        return  # a source reads its table; it does not build it
    if direction is Direction.UPSTREAM and not is_source:
        return
    own = graph.edge(EdgeKind.MATERIALISES, node_id, node.relation_id)
    for edge in graph.in_edges(node.relation_id, _MATERIALISES):
        other = graph.nodes[edge.upstream]
        if other.id == node_id or (other.kind is NodeKind.SOURCE) == is_source:
            continue
        yield other.id, (own, edge) if own else (edge,)


def traverse(
    graph: MetadataGraph,
    start: Iterable[str],
    direction: Direction,
    granularity: Granularity = Granularity.MODEL,
    max_depth: int | None = None,
    max_nodes: int | None = None,
) -> Traversal:
    """Breadth-first traversal from ``start`` (node IDs, or column IDs at column level)."""
    starts = tuple(dict.fromkeys(start))
    known = graph.columns if granularity is Granularity.COLUMN else graph.nodes
    for ref in starts:
        if ref not in known:
            raise KeyError(f"unknown {granularity.value}: {ref}")

    result = Traversal(starts, direction, granularity)
    # Each ref's path, closed or not (``closes``), and its depth on that path. A ref reached first
    # by a closed path is expanded again if an open path reaches it: that once, it takes only the
    # steps that need an open path, and opens what it reached before (LP-5d3).
    closed: dict[str, bool] = {}
    expanded: dict[str, bool] = {}
    queue: deque[tuple[str, int, bool]] = deque()
    for ref in starts:
        result.reached[ref] = Reached(ref, 0)
        closed[ref] = False
        queue.append((ref, 0, False))

    while queue:
        ref, depth, shut = queue.popleft()
        again = not shut and expanded.get(ref, False)
        expanded[ref] = shut
        for step in sorted(steps(graph, ref, direction, granularity), key=_step_order):
            barred = needs_open(step, direction)
            if shut and barred:
                continue
            onward = shut or closes(step, direction)
            taken = again and not barred  # taken when this ref was expanded closed
            seen = result.reached.get(step.ref)
            if seen is not None:
                if step.ref not in starts and not taken:
                    seen.via.append((ref, step))
                if closed[step.ref] and not onward:
                    closed[step.ref] = False
                    queue.append((step.ref, depth + 1, False))
                continue
            if max_depth is not None and depth >= max_depth:
                result.truncated = True
                continue
            if max_nodes is not None and len(result.reached) >= max_nodes:
                result.truncated = True
                continue
            result.reached[step.ref] = Reached(step.ref, depth + 1, [(ref, step)])
            closed[step.ref] = onward
            queue.append((step.ref, depth + 1, onward))
    return result


def _step_order(step: Step) -> tuple[str, str]:
    return (step.ref, step.edges[0].kind.value)
