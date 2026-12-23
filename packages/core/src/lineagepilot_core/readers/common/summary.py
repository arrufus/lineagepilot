"""A reader's summary as the protocol gives it, and free text cut to show (LP-m5a).

Each reader of protocol 2 gave its summary the same way until LP-m5a; Airflow's still comes from
protocol 1's view (``readers.airflow.view``).
"""

from __future__ import annotations

from collections.abc import Iterable
from itertools import islice
from typing import Any

from lineagepilot_core.graph.model import (
    TOOL_KINDS,
    BundleRead,
    EdgeKind,
    MetadataGraph,
    Node,
    ReaderSummary,
)
from lineagepilot_core.parsers.dbt_semantic import SEMANTIC_TOOL

# Free text from the workspace is cut to this many characters (design section 9)
TEXT_LIMIT = 4000

# The most Databricks bundles a summary names, as the protocol's schema has it
MAX_BUNDLES = 50

# The edges by which a reader's node uses dbt's, which its summary counts as links (LP-q4c8)
LINKS = (EdgeKind.ORCHESTRATES, EdgeKind.LOADS, EdgeKind.CONSUMES)


def clip(text: str | None) -> str | None:
    """``text``, cut to ``TEXT_LIMIT`` characters with an ellipsis."""
    if text is None or len(text) <= TEXT_LIMIT:
        return text
    return text[: TEXT_LIMIT - 1] + "…"


def links_to_dbt(graph: MetadataGraph, ours: Iterable[Node]) -> int:
    """A summary's ``links``: the edges by which a reader's nodes run, load or read dbt's, to a
    node of dbt's, one of its columns, or the dbt semantic layer's. An edge to a node of a tool's
    is not one, such as a Looker dashboard's to a view or a Databricks dataset's to another."""
    count = 0
    for node in ours:
        for edge in graph.out_edges(node.id, LINKS):
            target = graph.nodes.get(edge.downstream)
            if target is None and (column := graph.columns.get(edge.downstream)) is not None:
                target = graph.nodes.get(column.node_id)
            count += target is not None and _of_dbt(target)
    return count


def _of_dbt(node: Node) -> bool:
    return node.kind not in TOOL_KINDS or node.tool == SEMANTIC_TOOL


def reader_summary_json(tool: str, summary: Any, not_read: str) -> dict[str, Any]:
    """A reader's summary as the protocol's ``ReaderSummary``; for a reader with none, not
    analysed because ``not_read``."""
    if not isinstance(summary, ReaderSummary):
        summary = ReaderSummary(tool=tool, analysed=False, reason=not_read)
    result: dict[str, Any] = {
        "tool": tool,
        "analysed": summary.analysed,
        "reason": clip(summary.reason),
        "paths": [clip(p) for p in summary.paths],
        "files": summary.files,
        "pipelines": summary.pipelines,
        "tasks": summary.tasks,
        "consumers": summary.consumers,
        "links": summary.links,
        "unknowns": summary.unknowns,
        "opaqueTasks": summary.opaque_tasks,
        "unlinked": summary.unlinked,
        "problems": [clip(p) for p in summary.problems],
        # The export a reader read in place of the tool's files (protocol 3): task W.12 sets it
        "export": None,
    }
    if summary.bundles:  # optional, and sent only then
        result["bundles"] = bundles_json(summary.bundles)
    return result


def bundles_json(bundles: Iterable[BundleRead]) -> list[dict[str, Any]]:
    """Databricks bundles as the protocol's ``ReaderBundle``, the first ``MAX_BUNDLES``."""
    return [
        {"name": clip(b.name), "target": clip(b.target), "reason": clip(b.reason)}
        for b in islice(bundles, MAX_BUNDLES)
    ]
