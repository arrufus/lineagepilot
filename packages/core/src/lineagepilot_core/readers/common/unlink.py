"""Taking a reader's part out of the graph a step at a time (LP-qji).

A reader's link may take out thousands of nodes it added before, each with its columns and
edges; the language server does that between requests.
"""

from __future__ import annotations

from collections.abc import Iterable

from lineagepilot_core.graph.model import MetadataGraph
from lineagepilot_core.steps import Steps

# About a millisecond's work a step
NODES_A_STEP = 50


def remove_nodes_in_steps(graph: MetadataGraph, node_ids: Iterable[str]) -> Steps[None]:
    """Remove each node, with its columns, its edges and its consumer lineage, a few a step."""
    for n, node_id in enumerate(list(node_ids)):
        if n % NODES_A_STEP == 0:
            yield
        graph.remove_node(node_id)
        graph.consumer_lineage.pop(node_id, None)
