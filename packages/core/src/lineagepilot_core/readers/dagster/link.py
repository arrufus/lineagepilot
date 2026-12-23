"""What a read of the Dagster definitions adds to a graph, and its summary (tasks 8.2 to 8.4).

A read is JSON from the reader's child process (``scan_dagster``), so its shape is checked here
before anything from it is used. What the reader adds is composed on top of the indexed graph and
taken out again whole: nodes with the tool ``dagster``, and unknowns from ``dagster_defs``.

What becomes what is the mapping note's (design_next_phase section 7.1): a code location is a
pipeline, ``dagster:<location>``; a dbt asset definition is a task in it,
``dagster:<location>.<definition>``, which ``orchestrates`` each dbt node it materialises. The
definition's ``assetKeys`` property has each node's asset key (task 8.5). When they cannot be
read, the definition has an unknown that says so, beside its links. An asset job and a schedule
are pipelines, ``dagster:<location>/job/<name>`` and ``dagster:<location>/schedule/<name>``, each
one link as a whole that ``orchestrates`` the dbt nodes it runs (task 8.6). A non-dbt asset that
reads dbt nodes is a task in its code location, ``dagster:<location>.<key>``, with the key's parts
joined by ``/``, that ``consumes`` each of them (task 8.7, D-b).

A definition's node has, besides the file it is written in, the workspace modules that file imports
or reads in, and those that they do in turn (``config_paths``, LP-7po5), such as the module of its
``DbtProject``: a change to one is a change to it.
"""

from __future__ import annotations

import posixpath
from collections.abc import Iterator, Mapping
from typing import Any

from lineagepilot_core.graph.ids import pipeline_task_id
from lineagepilot_core.graph.model import (
    DAGSTER,
    ArtifactVersion,
    Confidence,
    EdgeKind,
    Evidence,
    Location,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    ReaderSummary,
    Unresolved,
)
from lineagepilot_core.readers.common.categories import UnknownCategory, explanation, label
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.records import CATEGORIES, MAX_NAME
from lineagepilot_core.readers.common.references import References, link_annotated
from lineagepilot_core.readers.common.scan_file import each, objects, strings
from lineagepilot_core.readers.common.summary import clip, links_to_dbt
from lineagepilot_core.readers.common.unlink import remove_nodes_in_steps
from lineagepilot_core.steps import Steps, finish

DAGSTER_ORIGINS = frozenset({Origin.DAGSTER_DEFS})
FILE_KINDS = ("components", "projects", "workspaces", "python")
# A read cannot make the summary list more problems than this
_MAX_PROBLEMS = 100
NOT_READ = "the Dagster definitions were not read"
# Notes kept on one node
_NOTES_KEPT = 10
# What the review says a dbt asset definition does to a node
HOW = "dbt, through Dagster"
# What the review says a non-dbt asset does with a dbt node
READS = "reads, as a Dagster asset"
ASSET = "asset"
_CONFIDENCES = {c.value for c in Confidence}
# What a file the reader could not read, or not all of, is unknown for (LP-26n)
_UNREAD = frozenset({UnknownCategory.SYNTAX_ERROR.value, UnknownCategory.LIMIT.value})


def unlink_dagster(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph as it was indexed."""
    finish(_unlink_in_steps(graph))
    graph.readers.pop(DAGSTER, None)


def _unlink_in_steps(graph: MetadataGraph) -> Steps[None]:
    """What ``unlink_dagster`` takes out, but its summary, a few nodes at a step."""
    ours = [n.id for n in graph.nodes.values() if n.tool == DAGSTER]
    yield from remove_nodes_in_steps(graph, ours)
    yield
    graph.unresolved = [u for u in graph.unresolved if not _ours(u)]


def _ours(unknown: Unresolved) -> bool:
    """One of this reader's unknowns: from its read, or from the annotation file about one of its
    tasks (task 8.8)."""
    if unknown.evidence.origin is Origin.ANNOTATION:
        return unknown.subject.startswith(f"{DAGSTER}:")
    return unknown.evidence.origin in DAGSTER_ORIGINS


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from Dagster, so nobody reads that as "nothing runs it"."""
    unlink_dagster(graph)
    graph.readers[DAGSTER] = ReaderSummary(tool=DAGSTER, analysed=False, reason=reason)


def link_dagster(graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
    """Replace the graph's Dagster part with this read's. See ``scan_dagster`` for the input."""
    return finish(link_dagster_in_steps(graph, scan))


def link_dagster_in_steps(
    graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
) -> Steps[ReaderSummary]:
    """``link_dagster``, a step at a time (``Reader.link_in_steps``)."""
    graph.readers.pop(DAGSTER, None)
    if reading is not None:
        graph.readers[DAGSTER] = ReaderSummary(tool=DAGSTER, analysed=False, reason=reading)
    yield from _unlink_in_steps(graph)
    linker = _Linker(graph, scan)
    yield from linker.run()
    yield
    files = scan.get("files") if isinstance(scan.get("files"), dict) else {}
    count = sum(len(strings(files.get(kind))) for kind in FILE_KINDS)
    paths = tuple(strings(scan.get("paths")))
    analysed, reason = True, None
    if linker.declared:
        pass  # the annotation file declares Dagster tasks: they are linked, whatever was found
    elif not count and paths == (WORKSPACE,):
        # By default the whole workspace is read: finding nothing there means there is no Dagster
        reason = "no Dagster files found in the workspace"
    elif not count:
        # Folders someone chose that hold nothing: as the DAG scan says, they may be elsewhere
        analysed = False
        reason = (
            f"no Dagster files were found in {', '.join(paths) or 'the folders set'}; "
            "set lineagePilot.dagster.paths if they are elsewhere"
        )
    ours = [n for n in graph.nodes.values() if n.tool == DAGSTER]
    summary = ReaderSummary(
        tool=DAGSTER,
        analysed=analysed,
        reason=reason,
        paths=paths,
        files=count,
        pipelines=sum(n.kind is NodeKind.PIPELINE for n in ours),
        tasks=sum(n.kind is NodeKind.TASK for n in ours),
        links=links_to_dbt(graph, ours),
        unknowns=sum(1 for u in graph.unresolved if _ours(u)),
        problems=tuple(strings(scan.get("problems"))[:_MAX_PROBLEMS]),
    )
    graph.readers[DAGSTER] = summary
    return summary


class _Linker:
    def __init__(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> None:
        self.graph = graph
        # Its lists are taken a record at a time, and not kept: from a scan file, they are
        # decoded a batch at a time as they are taken (LP-ey9)
        self.scan = scan
        project = scan.get("project")
        self.project = project if isinstance(project, str) and project else "."
        hashes = scan.get("hashes")
        self.hashes = hashes if isinstance(hashes, dict) else {}
        modules = scan.get("modules")
        self.modules = modules if isinstance(modules, Mapping) else {}
        annotations = scan.get("annotations") if isinstance(scan.get("annotations"), dict) else {}
        file = annotations.get("file")
        self.annotation_file = file if isinstance(file, str) and file else None
        self.annotations = [a for a in objects(annotations.get("tasks")) if _declared(a)]
        self.acknowledged = objects(annotations.get("acknowledged"))
        # An annotated task's own unknowns are answered by its annotation, as for Airflow
        self.annotated = {
            pipeline_task_id(DAGSTER, a["dag_id"], a["task"]) for a in self.annotations
        }
        self.declared = 0
        self.references = References(graph)

    def _runs_and_kinds(self) -> Iterator[tuple[dict[str, Any], str]]:
        for subkind, key in (("job", "jobs"), ("schedule", "schedules")):
            for record in each(self.scan.get(key)):
                yield record, subkind

    def run(self) -> Steps[None]:
        for record in each(self.scan.get("definitions")):
            yield
            if _well_formed(record) and record.get("status") == "resolved":
                self._definition(record)
        for record in each(self.scan.get("unknowns")):
            yield
            if _well_formed(record) and record.get("category") in CATEGORIES:
                self._unknown(record)
        for record, subkind in self._runs_and_kinds():
            yield
            if not _well_formed(record):
                continue
            if record.get("status") == "resolved":
                self._runs(record, subkind)
            elif record.get("category") in CATEGORIES:
                self._unknown(record, self._run_node(record, subkind))
        for record in each(self.scan.get("assets")):
            yield
            if not _well_formed(record):
                continue
            if record.get("status") == "resolved":
                self._reads(record)
            elif record.get("category") in CATEGORIES:
                self._unknown(record, self._definition_node(record, ASSET))
        for record in each(self.scan.get("located")):
            yield
            if _well_formed(record) and record.get("category") in CATEGORIES:
                node = (
                    self._location_node(record["location"])
                    if record.get("of") == "location"
                    else self._definition_node(record, ASSET)
                )
                self._unknown(record, node)
        for record in each(self.scan.get("unread")):
            yield
            if _unread_well_formed(record):
                self._unread(record)
        for annotation in self.annotations:
            yield
            self._annotation(annotation)

    # Paths and evidence

    def _path(self, file: str) -> str:
        """A path in the workspace, relative to the project, as every other path in the graph."""
        return file if self.project == "." else posixpath.relpath(file, self.project)

    def _modules(self, file: str) -> list[str]:
        """The workspace modules that reading a definitions file read: its code runs theirs, so a
        change to one may change what it defines (LP-7po5)."""
        return [self._path(m) for m in strings(self.modules.get(file)) if m]

    def _evidence(self, record: dict[str, Any], confidence: str) -> Evidence:
        path = self._path(record["file"])
        line = max(record["line"] - 1, 0)
        sha256 = self.hashes.get(record["file"])
        return Evidence(
            Origin.DAGSTER_DEFS,
            Confidence(confidence),
            ArtifactVersion(path, sha256 if isinstance(sha256, str) else None),
            Location(path, line, 0, line, 0),
        )

    # Nodes

    def _location_node(self, location: str) -> Node:
        node_id = f"{DAGSTER}:{location}"
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        return self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.PIPELINE,
                name=location,
                tool=DAGSTER,
                subkind="code_location",
                properties={"pipeline": location, "tasks": {}, "notes": []},
            )
        )

    def _definition_node(self, record: dict[str, Any], subkind: str = "dbt_assets") -> Node:
        location, name = record["location"], record["name"]
        self._location_node(location)
        node_id = pipeline_task_id(DAGSTER, location, name)
        node = self.graph.nodes.get(node_id)
        if node is None:
            node = self.graph.add_node(
                Node(
                    id=node_id,
                    kind=NodeKind.TASK,
                    name=name,
                    tool=DAGSTER,
                    subkind=subkind,
                    file_path=self._path(record["file"]),
                    config_paths=self._modules(record["file"]),
                    properties={
                        "pipeline": location,
                        "operator": record.get("api")
                        if isinstance(record.get("api"), str)
                        else None,
                        "line": max(record["line"] - 1, 0),
                        "col": 0,
                        "tasks": {},
                        "notes": [],
                    },
                )
            )
        notes = node.properties["notes"]
        for note in strings(record.get("notes")):
            if note not in notes and len(notes) < _NOTES_KEPT:
                notes.append(note)
        if not record.get("in_dg_project", True):
            note = "no dg project holds this component: its code location is named after its folder"
            if note not in notes and len(notes) < _NOTES_KEPT:
                notes.append(note)
        return node

    # Links

    def _definition(self, record: dict[str, Any]) -> None:
        node = self._definition_node(record)
        for key in ("select", "exclude", "selector"):
            if isinstance(record.get(key), str):
                node.properties[key] = record[key]
        keys = _keys(record.get("keys"))
        if keys:
            node.properties["assetKeys"] = keys
        confidence = record.get("confidence")
        confidence = confidence if confidence in _CONFIDENCES else Confidence.HEURISTIC.value
        evidence = self._evidence(record, confidence)
        selected = strings(record.get("nodes"))
        for uid in selected:
            if uid not in self.graph.nodes:
                self._missing(node, record, uid)
                continue
            self.graph.add_edge(EdgeKind.ORCHESTRATES, node.id, uid, evidence, transformation=HOW)
        unread = record.get("keys_unknown")
        if isinstance(unread, dict) and unread.get("category") in CATEGORIES:
            # The links stand: only matching by key, for jobs and downstream assets, is lost
            self._unknown({**record, **unread})
        if not selected:
            selection = record.get("select") or "everything"
            self.graph.add_unresolved(
                Unresolved(
                    subject=node.id,
                    reference="selects nothing",
                    reason=f"{selection} matches no node in this manifest: was a model renamed?",
                    evidence=self._evidence(record, Confidence.HEURISTIC.value),
                )
            )

    # The annotation file (task 8.8)

    def _annotation(self, annotation: dict[str, Any]) -> None:
        """A Dagster task the annotation file declares, with what it reads, runs or writes, from
        origin ``annotation``, ``declared``: what it ``produces`` is ``loads`` for a source
        (``references.written``). It is the reader's own node when the reader found it, and is
        made when it did not."""
        file = self.annotation_file or ""
        record = {
            "location": annotation["dag_id"],
            "name": annotation["task"],
            "file": file,
            "line": 1,
        }
        node = self.graph.nodes.get(
            pipeline_task_id(DAGSTER, annotation["dag_id"], annotation["task"])
        )
        node = node or self._definition_node(record, ASSET)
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
        link_annotated(self.graph, self.references, node.id, annotation, file, evidence)

    # Assets downstream (task 8.7)

    def _reads(self, record: dict[str, Any]) -> None:
        """A non-dbt asset, a task in its code location, that ``consumes`` the dbt nodes it
        depends on (D-b)."""
        node = self._definition_node(record, ASSET)
        confidence = record.get("confidence")
        confidence = confidence if confidence in _CONFIDENCES else Confidence.HEURISTIC.value
        evidence = self._evidence(record, confidence)
        for uid in strings(record.get("nodes")):
            if uid not in self.graph.nodes:
                self._missing(node, record, uid)
                continue
            self.graph.add_edge(EdgeKind.CONSUMES, node.id, uid, evidence, transformation=READS)
        unread = record.get("deps_unknown")
        if isinstance(unread, dict) and unread.get("category") in CATEGORIES:
            self._unknown({**record, **unread}, node)

    # Jobs and schedules (task 8.6)

    def _run_node(self, record: dict[str, Any], subkind: str) -> Node:
        """A job or a schedule: a pipeline that is one link as a whole, as a Cosmos DbtDag is."""
        location, name = record["location"], record["name"]
        node_id = f"{DAGSTER}:{location}/{subkind}/{name}"
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        properties: dict[str, Any] = {
            # The review groups it with its code location's definitions (task 8.9)
            "pipeline": location,
            "location": location,
            "operator": record.get("api") if isinstance(record.get("api"), str) else None,
            "line": max(record["line"] - 1, 0),
            "col": 0,
            "tasks": {},
            "notes": [n for n in strings(record.get("notes"))][:_NOTES_KEPT],
        }
        if subkind == "schedule":
            for key, prop in (("job_name", "job"), ("cron", "cron")):
                if isinstance(record.get(key), str):
                    properties[prop] = clip(record[key])
        return self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.PIPELINE,
                name=name,
                tool=DAGSTER,
                subkind=subkind,
                file_path=self._path(record["file"]),
                config_paths=self._modules(record["file"]),
                properties=properties,
            )
        )

    def _runs(self, record: dict[str, Any], subkind: str) -> None:
        node = self._run_node(record, subkind)
        confidence = record.get("confidence")
        confidence = confidence if confidence in _CONFIDENCES else Confidence.HEURISTIC.value
        evidence = self._evidence(record, confidence)
        for uid in strings(record.get("nodes")):
            if uid not in self.graph.nodes:
                self._missing(node, record, uid)
                continue
            self.graph.add_edge(EdgeKind.ORCHESTRATES, node.id, uid, evidence, transformation=HOW)
        unread = record.get("keys_unknown")
        if isinstance(unread, dict) and unread.get("category") in CATEGORIES:
            self._unknown({**record, **unread}, node)

    def _missing(self, node: Node, record: dict[str, Any], uid: str) -> None:
        self.graph.add_unresolved(
            Unresolved(
                subject=node.id,
                reference=uid,
                reason="the definition names this node, but the manifest in the graph does not "
                "have it; it may be stale",
                evidence=self._evidence(record, Confidence.HEURISTIC.value),
            )
        )

    # Unknowns

    def _unknown(self, record: dict[str, Any], node: Node | None = None) -> None:
        node = node or self._definition_node(record)
        if node.id in self.annotated or _answered(record, self.acknowledged):
            return
        category = record["category"]
        reason = record.get("reason") if isinstance(record.get("reason"), str) else "not read"
        where = f"{self._path(record['file'])}:{record['line']}"
        self.graph.add_unresolved(
            Unresolved(
                subject=node.id,
                reference=label(category),
                reason=f"{where}: {clip(reason)}. {explanation(category)}",
                evidence=self._evidence(record, Confidence.HEURISTIC.value),
            )
        )

    def _unread(self, record: dict[str, Any]) -> None:
        """A file not read, or not all of: an unknown about the whole file, named with the tool
        as the other readers name theirs, so the review lists it under Dagster (LP-26n). The
        annotation file answers it by its file, and its line."""
        if _answered(record, self.acknowledged):
            return
        category = record["category"]
        reason = record.get("reason") if isinstance(record.get("reason"), str) else "not read"
        path = self._path(record["file"])
        self.graph.add_unresolved(
            Unresolved(
                subject=f"{DAGSTER}:{path}",
                reference=label(category),
                reason=f"{path}:{record['line']}: {clip(reason)}. {explanation(category)}",
                evidence=self._evidence(record, Confidence.HEURISTIC.value),
            )
        )


def _unread_well_formed(record: dict[str, Any]) -> bool:
    """A file the child process says it could not read, or not all of: a syntax error or a limit
    (LP-26n), with its file and line."""
    return (
        record.get("category") in _UNREAD
        and isinstance(record.get("file"), str)
        and bool(record["file"])
        and isinstance(record.get("line"), int)
        and not isinstance(record.get("line"), bool)
    )


def _keys(value: Any) -> dict[str, str]:
    """Each node's asset key as Dagster writes one, its parts joined by ``/``, for nodes whose key
    is a list of strings of a size that can be shown."""
    if not isinstance(value, dict):
        return {}
    return {
        uid: "/".join(parts)
        for uid, parts in value.items()
        if isinstance(uid, str)
        and isinstance(parts, list)
        and parts
        and all(isinstance(p, str) for p in parts)
        and sum(len(p) for p in parts) <= MAX_NAME
    }


def _declared(annotation: dict[str, Any]) -> bool:
    """An annotation from the child process that names its pipeline and task, as strings."""
    return all(
        isinstance(annotation.get(k), str) and annotation[k] and len(annotation[k]) <= MAX_NAME
        for k in ("dag_id", "task")
    )


def _answered(record: dict[str, Any], acknowledged: list[dict[str, Any]]) -> bool:
    """Whether the annotation file acknowledges this unknown: by its file and line, its code
    location (``dag_id``) or its task (``task_id``), as the DAG scan's are."""
    for entry in acknowledged:
        if entry.get("file") and entry["file"] != record.get("file"):
            continue
        if entry.get("line") and entry["line"] != record.get("line"):
            continue
        if entry.get("dag_id") and entry["dag_id"] != record.get("location"):
            continue
        if entry.get("task_id") and entry["task_id"] != record.get("name"):
            continue
        return True
    return False


def _well_formed(record: dict[str, Any]) -> bool:
    """A record from the child process that names where it is, in names that can be shown."""
    return (
        all(isinstance(record.get(k), str) and record[k] for k in ("file", "location", "name"))
        and len(record["location"]) <= MAX_NAME
        and len(record["name"]) <= MAX_NAME
        and isinstance(record.get("line"), int)
        and not isinstance(record.get("line"), bool)
    )
