"""What the linkers of Phase 10's readers of pipelines share: Databricks' and GitHub Actions'.

A read is JSON from the reader's child process, so its shape is checked before anything from it is
used (``placed``). What a reader adds is composed on top of the indexed graph and taken out again
whole: nodes with its ``tool``, and unknowns from its ``origin`` or from the annotation file about
one of its tasks (``is_from``, ``unlink_in_steps``).

``PipelineLinker`` has what is the same whatever the tool: the evidence of a record, a dbt
command's edges or unknown, the annotation file's tasks and answers (tasks 5.2 and 8.8), and notes.
Which nodes there are, and what else joins them, is each reader's own.
"""

from __future__ import annotations

import posixpath
from collections.abc import Mapping
from typing import Any, ClassVar

from lineagepilot_core.graph.ids import id_name, pipeline_task_id
from lineagepilot_core.graph.model import (
    ArtifactVersion,
    Confidence,
    EdgeKind,
    Evidence,
    Location,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    Unresolved,
)
from lineagepilot_core.readers.common.categories import explanation, label
from lineagepilot_core.readers.common.records import CATEGORIES, MAX_NAME
from lineagepilot_core.readers.common.references import References, written
from lineagepilot_core.readers.common.scan_file import objects, strings
from lineagepilot_core.readers.common.summary import clip
from lineagepilot_core.readers.common.unlink import remove_nodes_in_steps
from lineagepilot_core.steps import Steps

# Notes kept on one node
NOTES_KEPT = 10
# The edges that link a task to dbt, which a summary counts
LINKS = (EdgeKind.ORCHESTRATES, EdgeKind.LOADS, EdgeKind.CONSUMES)
_CONFIDENCES = {c.value for c in Confidence}


def is_from(unknown: Unresolved, tool: str, origins: frozenset[Origin]) -> bool:
    """One of a reader's unknowns: from its read, or from the annotation file about one of its
    tasks."""
    if unknown.evidence.origin is Origin.ANNOTATION:
        return unknown.subject.startswith(f"{tool}:")
    return unknown.evidence.origin in origins


def unlink_in_steps(graph: MetadataGraph, tool: str, origins: frozenset[Origin]) -> Steps[None]:
    """Remove every node a reader's earlier read added, with its edges, and its unknowns."""
    ours = [n.id for n in graph.nodes.values() if n.tool == tool]
    yield from remove_nodes_in_steps(graph, ours)
    yield
    graph.unresolved = [u for u in graph.unresolved if not is_from(u, tool, origins)]


class PipelineLinker:
    """One read, linked into ``graph``."""

    tool: ClassVar[str]
    origin: ClassVar[Origin]
    # What the review says a task's dbt command does to a node: "dbt, through Databricks"
    how: ClassVar[str]

    def __init__(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> None:
        self.graph = graph
        self.scan = scan
        project = scan.get("project")
        self.project = project if isinstance(project, str) and project else "."
        hashes = scan.get("hashes")
        self.hashes = hashes if isinstance(hashes, dict) else {}
        annotations = scan.get("annotations") if isinstance(scan.get("annotations"), dict) else {}
        file = annotations.get("file")
        self.annotation_file = file if isinstance(file, str) and file else None
        self.annotations = [a for a in objects(annotations.get("tasks")) if _declared(a)]
        self.acknowledged = objects(annotations.get("acknowledged"))
        self.annotated = {self._declared_id(a) for a in self.annotations}
        self.references = References(graph)
        self.declared = 0
        self.opaque = 0
        self.unlinked = 0

    # Nodes

    def _note(self, node: Node, notes: list[str]) -> None:
        kept = node.properties["notes"]
        for note in notes:
            if note not in kept and len(kept) < NOTES_KEPT:
                kept.append(clip(note))

    # Links

    def _runs(self, node: Node, link: dict[str, Any]) -> None:
        """A dbt command of a task's: the nodes it runs, or the unknown that says why they cannot
        be known."""
        self._note(node, strings(link.get("notes")))
        if link.get("status") != "resolved":
            if link.get("category") in CATEGORIES:
                self._unknown(link, node.id, node)
            return
        confidence = link.get("confidence")
        confidence = confidence if confidence in _CONFIDENCES else Confidence.HEURISTIC.value
        evidence = self._evidence(link, confidence)
        for uid in strings(link.get("resolved_nodes")):
            if uid not in self.graph.nodes:
                self.graph.add_unresolved(
                    Unresolved(
                        subject=node.id,
                        reference=uid,
                        reason="the dbt command runs this node, but the manifest in the graph "
                        "does not have it; it may be stale",
                        evidence=self._evidence(link, Confidence.HEURISTIC.value),
                    )
                )
                continue
            self.graph.add_edge(
                EdgeKind.ORCHESTRATES, node.id, uid, evidence, transformation=self.how
            )

    # The annotation file

    def _declared_id(self, annotation: dict[str, Any]) -> str:
        """A declared task's ID: its pipeline as the annotation file writes it, which is its ID
        after ``<tool>:``, and its task, escaped as a reader escapes a task's name."""
        return pipeline_task_id(self.tool, annotation["dag_id"], id_name(annotation["task"]))

    def _annotation(self, annotation: dict[str, Any]) -> None:
        """A task the annotation file declares, with what it reads, runs or writes, from origin
        ``annotation``, ``declared``: what it ``produces`` is ``loads`` for a source
        (``references.written``). It is the reader's own node when the reader found it, and is
        made when it did not."""
        file = self.annotation_file or ""
        task_id = self._declared_id(annotation)
        node = self.graph.nodes.get(task_id)
        if node is None:
            pipeline_id = f"{self.tool}:{annotation['dag_id']}"
            if pipeline_id not in self.graph.nodes:
                self.graph.add_node(
                    Node(
                        id=pipeline_id,
                        kind=NodeKind.PIPELINE,
                        name=annotation["dag_id"],
                        tool=self.tool,
                        properties={"pipeline": annotation["dag_id"], "notes": []},
                    )
                )
            node = self.graph.add_node(
                Node(
                    id=task_id,
                    kind=NodeKind.TASK,
                    name=annotation["task"],
                    tool=self.tool,
                    properties={"pipeline": annotation["dag_id"], "operator": None, "notes": []},
                )
            )
        owner = annotation.get("owner")
        if isinstance(owner, str) and owner:
            node.owner = owner
        path = self._path(file) if file else None
        evidence = Evidence(
            Origin.ANNOTATION,
            Confidence.DECLARED,
            ArtifactVersion(path) if path else None,
            Location(path) if path else None,
        )
        self.declared += 1
        for how in ("consumes", "produces", "transforms", "validates"):
            for reference in strings(annotation.get(how)):
                found, _ = self.references.resolve(reference, writing=how == "produces")
                for target in found:
                    if how == "consumes":
                        kind = EdgeKind.CONSUMES
                    elif how == "produces":
                        kind = written(self.graph, target)
                    else:
                        kind = EdgeKind.ORCHESTRATES
                    self.graph.add_edge(kind, node.id, target, evidence, transformation=how)
                if not found:
                    self.graph.add_unresolved(
                        Unresolved(
                            subject=node.id,
                            reference=reference,
                            reason=f"{file} says this task {how} it, and no dbt node matches",
                            evidence=evidence,
                        )
                    )

    # Records

    def _path(self, file: str) -> str:
        """A path in the workspace, relative to the project, as every other path in the graph."""
        return file if self.project == "." else posixpath.relpath(file, self.project)

    def _evidence(self, record: dict[str, Any], confidence: str) -> Evidence:
        path = self._path(record["file"])
        line = max(record["line"] - 1, 0)
        sha256 = self.hashes.get(record["file"])
        return Evidence(
            self.origin,
            Confidence(confidence),
            ArtifactVersion(path, sha256 if isinstance(sha256, str) else None),
            Location(path, line, 0, line, 0),
        )

    def _unknown(self, record: dict[str, Any], subject: str, node: Node | None = None) -> None:
        """An unknown about ``subject``, unless the annotation file answers it: by declaring its
        task, or by acknowledging it."""
        if subject in self.annotated or (node is not None and node.id in self.annotated):
            return
        if _answered(record, node, self.acknowledged):
            return
        category = record["category"]
        reason = record.get("reason") if isinstance(record.get("reason"), str) else "not read"
        where = f"{self._path(record['file'])}:{record['line']}"
        self.graph.add_unresolved(
            Unresolved(
                subject=subject,
                reference=label(category),
                reason=f"{where}: {clip(reason)}. {explanation(category)}",
                evidence=self._evidence(record, Confidence.HEURISTIC.value),
            )
        )


def is_line(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 1


def placed(record: dict[str, Any]) -> bool:
    """A record from the child process that says where it is."""
    return (
        isinstance(record.get("file"), str) and bool(record["file"]) and is_line(record.get("line"))
    )


def _declared(annotation: dict[str, Any]) -> bool:
    """An annotation from the child process that names its pipeline and task, as strings."""
    return all(
        isinstance(annotation.get(k), str) and annotation[k] and len(annotation[k]) <= MAX_NAME
        for k in ("dag_id", "task")
    )


def _answered(
    record: dict[str, Any], node: Node | None, acknowledged: list[dict[str, Any]]
) -> bool:
    """Whether the annotation file acknowledges this unknown: by its file and line, its pipeline
    as its ID writes it after ``<tool>:`` (``dag_id``), or its task (``task_id``). The record names
    the ``pipeline`` of one that has no node."""
    pipeline = node.properties.get("pipeline") if node is not None else record.get("pipeline")
    for entry in acknowledged:
        if entry.get("file") and entry["file"] != record.get("file"):
            continue
        if entry.get("line") and entry["line"] != record.get("line"):
            continue
        if entry.get("dag_id") and entry["dag_id"] != pipeline:
            continue
        if entry.get("task_id") and entry["task_id"] != record.get("task"):
            continue
        return True
    return False
