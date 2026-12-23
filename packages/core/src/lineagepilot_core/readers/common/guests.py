"""A reader's part that adds to another reader's nodes, whichever of the two links last (D-ai,
task 11.6).

The OpenLineage reader puts an Airflow job's datasets on the Airflow reader's task. The server
links each reader's read when it is ready, in any order, and links one again alone when its files
change, so what is in the graph must not depend on which came last.

So a reader whose part may sit on another's nodes keeps it, already matched to dbt's nodes, as a
guest of that reader (``MetadataGraph.guests``, by the guest's tool). The guest puts its whole part
in, onto the host reader's nodes where they are there and onto nodes of its own where they are
not, and takes it out again: its own nodes, its unknowns, and the evidence and notes it added to
the host's nodes. The host takes its guests out before its own part is taken out, and puts them
in again once its new part is in. The guest's reader does the same with its own link. Either
order then ends with the same graph, as does either reader's part taken out alone.

A guest holds no graph and no read, so nothing it holds keeps either alive.
"""

from __future__ import annotations

from typing import Protocol

from lineagepilot_core.graph.model import MetadataGraph
from lineagepilot_core.steps import Steps


class Guest(Protocol):
    # The tools of the readers whose nodes the guest may add to
    hosts: frozenset[str]

    def detach(self, graph: MetadataGraph) -> Steps[None]:
        """Take out everything the guest put in."""
        ...

    def attach(self, graph: MetadataGraph) -> Steps[None]:
        """Put the guest's part in, onto the nodes the graph has now."""
        ...


def detach_guests(graph: MetadataGraph, host: str) -> Steps[None]:
    """Take out each guest of the ``host`` reader's, before its part is taken out."""
    for guest in list(graph.guests.values()):
        if host in guest.hosts:
            yield from guest.detach(graph)


def attach_guests(graph: MetadataGraph, host: str) -> Steps[None]:
    """Put each guest of the ``host`` reader's in again, once its part is in, or out."""
    for guest in list(graph.guests.values()):
        if host in guest.hosts:
            yield from guest.attach(graph)
