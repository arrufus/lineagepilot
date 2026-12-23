"""What a reader's file names, as dbt nodes: a dbt ID, a table's name, or a model's name.

Shared by the Airflow linker (its SQL tasks and its annotated tasks), the Dagster linker's annotated
tasks and the declared consumers of the annotation file (task 7.4), so each name is read the same
way wherever it is written, and a write into what it names is linked the same way (``written``).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Any

from lineagepilot_core.graph.ids import normalise_identifier
from lineagepilot_core.graph.model import (
    DBT_KINDS,
    Confidence,
    EdgeKind,
    Evidence,
    MetadataGraph,
    NodeKind,
    Unresolved,
)
from lineagepilot_core.readers.common.scan_file import strings

# What a task's entry in the annotation file says it does with the dbt nodes it names
ANNOTATED = ("consumes", "produces", "transforms", "validates")


def written(graph: MetadataGraph, target: str) -> EdgeKind:
    """What a task's write into a dbt node is (LP-7yh, the final phases' U2): ``loads`` for a
    source, whose table the task fills, so the task is upstream of it; ``orchestrates`` for
    anything else, which dbt builds, so the task runs it.

    Resolved ``writing``, a table a source reads is that source's, even when dbt builds it too,
    as a seed can: what fills the table loads the source."""
    node = graph.nodes.get(target)
    return (
        EdgeKind.LOADS
        if node is not None and node.kind is NodeKind.SOURCE
        else EdgeKind.ORCHESTRATES
    )


def link_annotated(
    graph: MetadataGraph,
    references: References,
    subject: str,
    annotation: Mapping[str, Any],
    file: str | None,
    evidence: Evidence,
) -> None:
    """A task's entry in the annotation file, as edges from ``subject``: it ``consumes`` what it
    reads, writes what it ``produces`` (``written``), and ``orchestrates`` what it transforms or
    validates. A table found by part of its name is ``heuristic``, as a declared consumer's is
    (LP-btt). A name that matches nothing is unresolved."""
    for how in ANNOTATED:
        for reference in strings(annotation.get(how)):
            found, partial = references.resolve(reference, writing=how == "produces")
            sure = replace(evidence, confidence=Confidence.HEURISTIC) if partial else evidence
            for target in found:
                if how == "consumes":
                    kind = EdgeKind.CONSUMES
                elif how == "produces":
                    kind = written(graph, target)
                else:
                    kind = EdgeKind.ORCHESTRATES
                graph.add_edge(kind, subject, target, sure, transformation=how)
            if not found:
                graph.add_unresolved(
                    Unresolved(
                        subject=subject,
                        reference=reference,
                        reason=f"{file} says this task {how} it, and no dbt node matches",
                        evidence=evidence,
                    )
                )


@dataclass(frozen=True, slots=True)
class TableMatch:
    """What a table's name matched: the dbt nodes it belongs to, whether by a partial name, and,
    for a partial name several relations end with, those relations (D-m)."""

    nodes: list[str] = field(default_factory=list)
    partial: bool = False
    several: list[str] = field(default_factory=list)


class References:
    """Names to dbt nodes, in one graph. The index of tables by partial name is built once."""

    def __init__(self, graph: MetadataGraph) -> None:
        self.graph = graph
        self._suffixes: dict[str, set[str]] | None = None

    def resolve(self, reference: str, writing: bool = False) -> tuple[list[str], bool]:
        """What an annotation names: a dbt ID, a table name, or a model's name if it is unique.
        ``writing``: what a task writes, for which a table's name is the sources that read it."""
        node = self.graph.nodes.get(reference)
        if node is not None and node.kind in DBT_KINDS:
            return [reference], False
        if "." in reference:
            return self.table(reference.split("."), writing)
        named = [
            n.id
            for n in self.graph.nodes.values()
            if n.kind in DBT_KINDS and n.name.lower() == reference.lower()
        ]
        if len(named) == 1:
            return named, False
        return ([], False) if named else self.table([reference], writing)

    def table(self, parts: list[str | None], writing: bool = False) -> tuple[list[str], bool]:
        """The dbt nodes for ``[database, schema, table]``, and whether that was by a partial name.

        A partial name counts only if exactly one relation in the graph ends with it. A table
        is what builds it, or else the sources that read it; ``writing``, the sources that read
        it first (LP-7yh).
        """
        found = self.match(parts, writing)
        return found.nodes, found.partial

    def match(
        self, parts: list[str | None], writing: bool = False, quoted: bool = False
    ) -> TableMatch:
        """As ``table``, and the relations a partial name several of them end with. ``quoted``:
        the parts are written in the warehouse as they are, as a case-sensitive naming convention
        of dlt's writes them, so Snowflake keeps their case."""
        adapter = self.graph.adapter_type
        names = [normalise_identifier(p, adapter, quoted) for p in parts if p]
        if not names:
            return TableMatch()
        key = ".".join(names)
        full = f"relation:{key}"
        if full in self.graph.nodes:
            return TableMatch(self._owners(full, writing))
        matches = self._by_suffix().get(key, set())
        if len(matches) > 1:
            return TableMatch(several=sorted(matches))
        if not matches:
            return TableMatch()
        return TableMatch(self._owners(next(iter(matches)), writing), partial=True)

    def builders(self, relation: str) -> list[str]:
        """Who a relation belongs to: what builds it, or else the sources that read it."""
        return self._builders(relation)

    def _builders(self, relation: str) -> list[str]:
        """Who the table belongs to: what builds it, or else the sources that read it."""
        return self._owners(relation, False)

    def _owners(self, relation: str, writing: bool) -> list[str]:
        """What builds the table, or else the sources that read it; ``writing``, the other way
        round: a task that fills a table a source reads loads that source."""
        nodes = self.graph.logical_nodes_for(relation)
        sources = [n.id for n in nodes if n.kind is NodeKind.SOURCE]
        built = [n.id for n in nodes if n.kind is not NodeKind.SOURCE]
        first, then = (sources, built) if writing else (built, sources)
        return sorted(first or then)

    def _by_suffix(self) -> dict[str, set[str]]:
        if self._suffixes is None:
            self._suffixes = {}
            for node in self.graph.nodes.values():
                if node.kind is NodeKind.RELATION:
                    parts = node.id.removeprefix("relation:").split(".")
                    for start in range(1, len(parts)):
                        key = ".".join(parts[start:])
                        self._suffixes.setdefault(key, set()).add(node.id)
        return self._suffixes
