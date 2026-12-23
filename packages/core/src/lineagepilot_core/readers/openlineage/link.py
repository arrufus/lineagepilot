"""What a read of the OpenLineage files adds to a graph, and its summary (task 11.6).

A read is JSON from the reader's child process (``scan_openlineage``), so its shape is checked
here before anything from it is used. What the reader adds is composed on top of the indexed graph
and taken out again whole: nodes with the tool ``openlineage``, unknowns from the origin
``openlineage``, and the evidence and notes it adds to Airflow's tasks (D-ai).

What becomes what is the mapping note's (design_next_phase section 7.1, Phase 11):

- **A root job** is a pipeline, ``openlineage:<namespace>/<name>``: the ``root`` of a job's
  ``parent`` facet, or else the job its ``parent`` names, or else the job itself. Its subkind is
  its ``jobType.jobType``, lowercased, or else ``job``.
- **A job with inputs or outputs** is a task in its root's pipeline, subkind ``job``,
  ``<pipeline>.<rest>``: its name less its root's and a dot, where it starts with them, or else
  its whole name; ``<namespace>/<name>`` for a job in another namespace than its root's.
- **Its outputs** ``load`` each dbt source whose relation the dataset names, and its inputs
  ``consume`` the dbt node whose relation it is: ``observed`` from a run event, whatever its
  ``eventType``, and ``declared`` from a job event; ``heuristic`` for a name matched in part. Each
  edge's evidence names the file, and the newest ``eventTime`` that showed it. A dataset's name is
  matched by its platform's rule (``naming``), without its host (D-w); a file's path by the
  ``TABLE`` identifiers of its ``symlinks`` facet, its own name first. An output into a dbt
  model's relation is D-u's unknown, and a name several relations end with D-m's, as are symlinks
  that name different relations. A dataset of any other namespace, and a name that matches no
  relation, are counted in the task's notes, not linked.
- **A job of Airflow's integration** (D-ai), named ``<dag_id>.<task_id>`` for a task the Airflow
  reader has, adds its edges, unknowns and notes to that task, with no node of its own. With
  Airflow off, or no such task, it is a task like any other. This part of the graph is a guest of
  Airflow's (``readers.common.guests``), so it never depends on which reader linked last. A job of
  the dbt integration is counted in the read, not linked.
- **The review states each file's newest event's date**, as a note on each task of its: the first,
  which the review's row shows.
- **In the graph** is a pipeline with a task that reads or writes a dbt node's relation, with all
  its tasks. Any other is counted as unlinked, with what it did not read.
- **The annotation file:** a task it declares for ``tool: openlineage`` is linked as declared, and
  answers its own unknowns; what it acknowledges answers the unknowns it names.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.graph.ids import (
    AIRFLOW_PREFIX,
    id_name,
    pipeline_node_id,
    pipeline_property,
    task_node_id,
)
from lineagepilot_core.graph.model import (
    AIRFLOW,
    OPENLINEAGE,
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
)
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.pipeline_linker import (
    NOTES_KEPT,
    PipelineLinker,
    is_from,
    placed,
    unlink_in_steps,
)
from lineagepilot_core.readers.common.records import CATEGORIES, MAX_NAME
from lineagepilot_core.readers.common.references import TableMatch
from lineagepilot_core.readers.common.scan_file import each, keys, objects, strings
from lineagepilot_core.readers.common.summary import clip, links_to_dbt
from lineagepilot_core.readers.openlineage.naming import (
    FILE,
    TABLE,
    TABLE_SCHEMES,
    Named,
    named,
)
from lineagepilot_core.steps import Steps, finish

OPENLINEAGE_ORIGINS = frozenset({Origin.OPENLINEAGE})
NOT_READ = "the OpenLineage files were not read"
LOADS = "loads, as its OpenLineage events show"
READS = "reads, as its OpenLineage events show"
# The integration whose jobs are Airflow's tasks (D-ai), as jobType writes it
AIRFLOW_INTEGRATION = "AIRFLOW"
# A read cannot make the summary list more problems than this
_MAX_PROBLEMS = 100
# Relations named in an unknown about several of them
_SEVERAL_SHOWN = 3
# The files a task's notes date, and the namespaces they name
_FILES_NOTED = 3
_NAMESPACES_NOTED = 3
# The other files a node lists as its own, beside its first
_CONFIG_KEPT = 100
# The protocol's longest ID
_MAX_ID = 4096
# Work a step: jobs matched, or edges taken off Airflow's tasks
_A_STEP = 50
_SUBKIND = re.compile(r"[a-z0-9_]{1,64}")
# The platforms whose namespaces name tables
_PLATFORMS = frozenset({"BigQuery", *(platform for platform, _ in TABLE_SCHEMES.values())})
_NO_HOST = (
    "a job of Airflow's integration, whose task the Airflow reader does not have, so it is a task "
    "of its own"
)
_RUN, _JOB = "run", "job"


def unlink_openlineage(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph, and Airflow's tasks, as
    they were linked."""
    finish(_unlink_in_steps(graph))
    graph.readers.pop(OPENLINEAGE, None)


def _unlink_in_steps(graph: MetadataGraph) -> Steps[None]:
    part = graph.guests.pop(OPENLINEAGE, None)
    if isinstance(part, _Part):
        yield from part.detach(graph)
    yield from unlink_in_steps(graph, OPENLINEAGE, OPENLINEAGE_ORIGINS)


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from OpenLineage, so nobody reads that as "nothing loads
    it"."""
    unlink_openlineage(graph)
    graph.readers[OPENLINEAGE] = ReaderSummary(tool=OPENLINEAGE, analysed=False, reason=reason)


def link_openlineage(graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
    """Replace the graph's OpenLineage part with this read's. See ``scan_openlineage``."""
    return finish(link_openlineage_in_steps(graph, scan))


def link_openlineage_in_steps(
    graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
) -> Steps[ReaderSummary]:
    """``link_openlineage``, a step at a time (``Reader.link_in_steps``).

    The read is matched to dbt's nodes first, into a part that holds no graph and no read
    (``_Part``). The part is then put in, and is the graph's guest of Airflow's: each time the
    Airflow reader links, it takes the part out first and puts it in again after (D-ai)."""
    graph.readers.pop(OPENLINEAGE, None)
    if reading is not None:
        graph.readers[OPENLINEAGE] = ReaderSummary(tool=OPENLINEAGE, analysed=False, reason=reading)
    yield from _unlink_in_steps(graph)
    planner = _Linker(graph, scan)
    part = yield from planner.plan()
    graph.guests[OPENLINEAGE] = part
    yield from part.place(graph, initial=True)
    assert part.summary is not None
    return part.summary


@dataclass(frozen=True)
class _Edge:
    kind: EdgeKind
    target: str
    evidence: Evidence
    how: str


@dataclass
class _Task:
    """A job with inputs or outputs, matched to dbt's nodes."""

    node_id: str
    name: str
    file: str
    line: int
    files: list[str]
    # The ID of the Airflow task a job of Airflow's integration names (D-ai)
    host: str | None = None
    edges: list[_Edge] = field(default_factory=list)
    unknowns: list[dict[str, Any]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    touches: bool = False
    paths: int = 0  # datasets that are a file's path, naming no table
    others: dict[str, int] = field(default_factory=dict)  # datasets of other namespaces
    unmatched: int = 0


@dataclass
class _Root:
    """A root job: a pipeline when a task of its own is in the graph."""

    node_id: str
    name: str
    subkind: str
    files: list[str]
    tasks: dict[str, _Task] = field(default_factory=dict)


@dataclass
class _Found:
    """What the read found that does not depend on Airflow's tasks."""

    paths: tuple[str, ...]
    files: int
    analysed: bool
    reason: str | None
    problems: tuple[str, ...]
    opaque: int
    file_unknowns: list[dict[str, Any]]


class _Part:
    """The read, matched to dbt's nodes, and what it put in the graph the last time: the graph's
    guest of Airflow's (``readers.common.guests``). It holds no graph and no read, only what the
    linker takes from the read: the project, the files' hashes and the annotation file's
    entries."""

    def __init__(
        self,
        context: dict[str, Any],
        roots: list[_Root],
        found: _Found,
    ) -> None:
        self.context = context
        self.roots = roots
        self.found = found
        hosted = any(t.host for root in roots for t in root.tasks.values())
        # A read with no job of Airflow's needs nothing from its tasks
        self.hosts = frozenset({AIRFLOW}) if hosted else frozenset()
        self.summary: ReaderSummary | None = None
        # What it added to Airflow's tasks: each edge's key, and each note
        self._edges: dict[tuple[EdgeKind, str, str], None] = {}
        self._notes: list[tuple[str, str]] = []

    # The guest's

    def detach(self, graph: MetadataGraph) -> Steps[None]:
        """Take out everything it put in: its evidence on Airflow's edges, each edge that has no
        other, and its notes on Airflow's tasks; then its own nodes and its unknowns."""
        for n, key in enumerate(list(self._edges)):
            if n % _A_STEP == 0:
                yield
            graph.remove_evidence(*key, Origin.OPENLINEAGE)
        self._edges.clear()
        for node_id, note in self._notes:
            node = graph.nodes.get(node_id)
            notes = node.properties.get("notes") if node is not None else None
            if isinstance(notes, list) and note in notes:
                notes.remove(note)
        self._notes.clear()
        yield from unlink_in_steps(graph, OPENLINEAGE, OPENLINEAGE_ORIGINS)

    def attach(self, graph: MetadataGraph) -> Steps[None]:
        yield from self.place(graph, initial=False)

    # Putting it in

    def place(self, graph: MetadataGraph, initial: bool) -> Steps[None]:
        """Put the part in, onto Airflow's tasks as the graph has them now, and count it. The
        summary is replaced only when it is still this part's: a read being linked again says so
        until it is."""
        yield from self.detach(graph)
        linker = _Linker(graph, self.context)
        opaque, unlinked, hosted = self.found.opaque, 0, 0
        for root in self.roots:
            yield
            own: list[_Task] = []
            for task in root.tasks.values():
                host = _host(graph, task.host)
                if host is None:
                    own.append(task)
                else:
                    hosted += self._on_host(graph, linker, host, task, root)
            if any(t.touches for t in own):
                opaque += yield from self._add(graph, linker, root, own)
            elif own:
                unlinked += 1
                # What its jobs did not read is counted too (LP-4dz6)
                opaque += sum(1 for t in own if t.unknowns and not t.edges)
        yield
        for record in self.found.file_unknowns:
            linker._unknown(record, f"{OPENLINEAGE}:{linker._path(record['file'])}")
        for annotation in linker.annotations:
            yield
            linker._annotation(annotation)
        if initial or graph.readers.get(OPENLINEAGE) is self.summary:
            self.summary = graph.readers[OPENLINEAGE] = self._summary(
                graph, hosted, opaque, unlinked
            )

    def _on_host(
        self, graph: MetadataGraph, linker: _Linker, host: Node, task: _Task, root: _Root
    ) -> int:
        """An Airflow job's edges, unknowns and notes, on the Airflow reader's task (D-ai): the
        edges to dbt's nodes it added, or added evidence to."""
        added = 0
        for edge in task.edges:
            if edge.target not in graph.nodes:
                continue
            key = (edge.kind, host.id, edge.target)
            graph.add_edge(*key, edge.evidence, transformation=edge.how)
            if key not in self._edges:
                self._edges[key] = None
                added += 1
        pipeline = pipeline_property(root.node_id)
        for unknown in task.unknowns:
            linker._unknown({**unknown, "pipeline": pipeline, "task": task.name}, host.id)
        notes = host.properties.get("notes")
        if isinstance(notes, list):
            for note in task.notes:
                note = clip(note) or ""
                if note not in notes and len(notes) < NOTES_KEPT:
                    notes.append(note)
                    self._notes.append((host.id, note))
        return added

    def _add(
        self, graph: MetadataGraph, linker: _Linker, root: _Root, own: list[_Task]
    ) -> Steps[int]:
        """A pipeline with a task in the graph, with all its own tasks; what could not be added,
        counted."""
        files = [*root.files, *(f for task in own for f in task.files)]
        pipeline = _node(
            graph,
            linker,
            Node(
                id=root.node_id,
                kind=NodeKind.PIPELINE,
                name=root.name,
                tool=OPENLINEAGE,
                subkind=root.subkind,
                properties={
                    "pipeline": pipeline_property(root.node_id),
                    "line": 0,
                    "col": 0,
                    "notes": [],
                },
            ),
            files,
        )
        if pipeline is None:
            return len(own)
        opaque = 0
        for task in own:
            yield
            node = _node(
                graph,
                linker,
                Node(
                    id=task.node_id,
                    kind=NodeKind.TASK,
                    name=task.name,
                    tool=OPENLINEAGE,
                    subkind="job",
                    properties={
                        "pipeline": pipeline.properties["pipeline"],
                        "operator": None,
                        "line": max(task.line - 1, 0),
                        "col": 0,
                        "notes": [],
                    },
                ),
                task.files,
            )
            if node is None:
                opaque += 1
                continue
            linker._note(node, task.notes)
            if task.host is not None:
                linker._note(node, [_NO_HOST])
            for edge in task.edges:
                if edge.target in graph.nodes:
                    graph.add_edge(
                        edge.kind, node.id, edge.target, edge.evidence, transformation=edge.how
                    )
            for unknown in task.unknowns:
                linker._unknown({**unknown, "task": task.name}, node.id, node)
        return opaque

    def _summary(
        self, graph: MetadataGraph, hosted: int, opaque: int, unlinked: int
    ) -> ReaderSummary:
        found = self.found
        ours = [n for n in graph.nodes.values() if n.tool == OPENLINEAGE]
        return ReaderSummary(
            tool=OPENLINEAGE,
            analysed=found.analysed,
            reason=found.reason,
            paths=found.paths,
            files=found.files,
            pipelines=sum(n.kind is NodeKind.PIPELINE for n in ours),
            tasks=sum(n.kind is NodeKind.TASK for n in ours),
            # The edges on Airflow's tasks are this read's links too
            links=links_to_dbt(graph, ours) + hosted,
            unknowns=sum(
                1 for u in graph.unresolved if is_from(u, OPENLINEAGE, OPENLINEAGE_ORIGINS)
            ),
            opaque_tasks=opaque,
            unlinked=unlinked,
            problems=found.problems,
        )


def _host(graph: MetadataGraph, host_id: str | None) -> Node | None:
    """The Airflow reader's task a job of Airflow's integration names, if the graph has it."""
    node = graph.nodes.get(host_id) if host_id is not None else None
    if node is None or node.tool != AIRFLOW or node.kind is not NodeKind.TASK:
        return None
    return node


def _node(graph: MetadataGraph, linker: _Linker, node: Node, files: list[str]) -> Node | None:
    """``node``, added with its files: the first its events are in, and the others as its
    settings' files. The node already there is kept when it is this reader's, of the same kind,
    such as a task the annotation file declared; None when another node has the ID."""
    existing = graph.nodes.get(node.id)
    if existing is not None:
        if existing.tool == OPENLINEAGE and existing.kind is node.kind:
            existing.properties.setdefault("notes", [])
            return existing
        return None
    paths = list(dict.fromkeys(linker._path(f) for f in files))
    node.file_path = paths[0] if paths else None
    node.config_paths = paths[1 : _CONFIG_KEPT + 1]
    return graph.add_node(node)


class _Linker(PipelineLinker):
    tool = OPENLINEAGE
    origin = Origin.OPENLINEAGE
    how = "dbt, through OpenLineage"

    def __init__(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> None:
        super().__init__(graph, scan)
        dates = scan.get("dates")
        self.dates = dates if isinstance(dates, dict) else {}
        self.planned_opaque = 0

    # Matching, before anything is added

    def plan(self) -> Steps[_Part]:
        jobs: list[dict[str, Any]] = []
        # Each job's type and files, for the root it may be
        known: dict[tuple[str, str], tuple[str | None, list[str]]] = {}
        for n, record in enumerate(each(self.scan.get("jobs"))):
            if n % _A_STEP == 0:
                yield
            if not _well_formed(record):
                self.planned_opaque += 1
                continue
            jobs.append(record)
            job_type = record.get("job_type")
            known[(record["namespace"], record["name"])] = (
                job_type if isinstance(job_type, str) else None,
                _files(record),
            )
        roots: dict[str, _Root] = {}
        for n, record in enumerate(jobs):
            if n % _A_STEP == 0:
                yield
            self._job(record, roots, known)
        yield
        found = self._found(len(jobs))
        context = {
            "project": self.project,
            "hashes": dict(self.hashes),
            "dates": dict(self.dates),
            "annotations": {
                "file": self.annotation_file,
                "tasks": list(self.annotations),
                "acknowledged": list(self.acknowledged),
            },
        }
        return _Part(context, list(roots.values()), found)

    def _found(self, jobs: int) -> _Found:
        scan = self.scan
        files = len(keys(scan.get("hashes")))
        paths = tuple(strings(scan.get("paths")))
        dbt_jobs = scan.get("dbt_jobs")
        analysed, reason = True, None
        if jobs or self.annotations:
            pass  # jobs were found, or the annotation file declares some
        elif not files and paths == (WORKSPACE,):
            reason = "no OpenLineage files found in the workspace"
        elif not files:
            analysed = False
            reason = (
                f"no OpenLineage files were found in {', '.join(paths) or 'the folders set'}; "
                "set lineagePilot.openlineage.paths if they are elsewhere"
            )
        elif _count(dbt_jobs) and dbt_jobs:
            reason = "the OpenLineage files hold jobs of dbt's integration only, which are not read"
        else:
            reason = "no OpenLineage jobs found in the files read"
        unknowns = [
            u for u in each(scan.get("unknowns")) if placed(u) and u.get("category") in CATEGORIES
        ]
        opaque = scan.get("opaque")
        return _Found(
            paths=paths,
            files=files,
            analysed=analysed,
            reason=reason,
            problems=tuple(strings(scan.get("problems"))[:_MAX_PROBLEMS]),
            opaque=(opaque if _count(opaque) else 0) + self.planned_opaque,
            file_unknowns=unknowns,
        )

    def _job(
        self,
        record: dict[str, Any],
        roots: dict[str, _Root],
        known: dict[tuple[str, str], tuple[str | None, list[str]]],
    ) -> None:
        namespace, name = record["namespace"], record["name"]
        root_key = _root(record) or (namespace, name)
        datasets = objects(record.get("datasets"))
        unknowns = [
            u
            for u in objects(record.get("unknowns"))
            if placed(u) and u.get("category") in CATEGORIES
        ]
        if not datasets and not unknowns:
            return  # a job with no inputs or outputs is no task
        pipeline_id = pipeline_node_id(OPENLINEAGE, *root_key)
        if namespace == root_key[0]:
            prefix = root_key[1] + "."
            rest = name[len(prefix) :] if name.startswith(prefix) and name != prefix else name
            task_id = task_node_id(pipeline_id, rest)
        else:
            rest = f"{namespace}/{name}"
            task_id = f"{pipeline_id}.{id_name(namespace)}/{id_name(name)}"
        if len(task_id) > _MAX_ID:
            self.planned_opaque += 1
            return
        files = _files(record)
        root = roots.get(pipeline_id)
        if root is None:
            job_type, root_files = known.get(root_key, (None, []))
            root = roots[pipeline_id] = _Root(
                pipeline_id, root_key[1], _subkind(job_type), root_files
            )
        task = root.tasks.get(task_id)
        if task is None:
            task = root.tasks[task_id] = _Task(
                task_id, rest, record["file"], record["line"], files or [record["file"]]
            )
            task.notes += self._dated(record)
        integration = record.get("integration")
        if (
            isinstance(integration, str)
            and integration.strip().upper() == AIRFLOW_INTEGRATION
            and "." in name.strip(".")
        ):
            task.host = AIRFLOW_PREFIX + name
        task.unknowns += unknowns
        for dataset in datasets:
            self._dataset(task, dataset)
        task.notes += _counted_notes(task)

    def _dated(self, record: dict[str, Any]) -> list[str]:
        """The review states each file's newest event's date (§6.8): a note for each file a job's
        events are in, the first of a task's notes."""
        files = _files(record)
        notes = []
        for file in files[:_FILES_NOTED]:
            date = self.dates.get(file)
            path = self._path(file)
            if isinstance(date, str) and date:
                notes.append(
                    f"its OpenLineage events are read from {path}, whose newest event is from "
                    f"{date}"
                )
            else:
                notes.append(
                    f"its OpenLineage events are read from {path}, whose events have no date"
                )
        if len(files) > _FILES_NOTED:
            notes.append(
                f"its OpenLineage events are read from {len(files) - _FILES_NOTED} more files"
            )
        return notes

    def _dataset(self, task: _Task, record: dict[str, Any]) -> None:
        direction = record.get("direction")
        namespace, name = record.get("namespace"), record.get("name")
        if direction not in ("input", "output") or not (_named(namespace) and _named(name)):
            return
        own = named(namespace, name)
        links = [
            named(link[0], link[1])
            for link in record.get("symlinks") or ()
            if isinstance(link, list) and len(link) == 2 and _named(link[0]) and _named(link[1])
        ]
        linked = list(dict.fromkeys(n for n in links if n.kind == TABLE and n != own))
        if own.kind != TABLE and not linked:
            if own.kind == FILE:
                task.paths += 1
            elif own.platform in _PLATFORMS:  # a table's namespace, with a name not in its form
                task.unmatched += 1
            else:
                task.others[own.platform] = task.others.get(own.platform, 0) + 1
            return
        writing = direction == "output"
        at = _first_seen(record) or {"file": task.file, "line": task.line}
        chosen: tuple[Named, TableMatch] | None = None
        if own.kind == TABLE:
            found = self.references.match(list(own.parts), writing)
            if found.nodes or found.several:
                chosen = (own, found)
        if chosen is None:
            matched = []
            for link in linked:
                found = self.references.match(list(link.parts), writing)
                if found.nodes or found.several:
                    matched.append((link, found))
            different = {tuple(found.nodes) or tuple(found.several) for _, found in matched}
            if len(different) > 1:
                task.touches = True
                shown = ", ".join(".".join(link.parts) for link, _ in matched[:_SEVERAL_SHOWN])
                reason = (
                    f"the dataset {name!r} has symlinks to {len(matched)} tables that are "
                    f"different dbt relations: {shown}"
                )
                task.unknowns.append({**at, "category": "not_literal", "reason": reason})
                return
            chosen = matched[0] if matched else None
        if chosen is None:
            task.unmatched += 1
            return
        self._matched(task, record, chosen, writing, at)

    def _matched(
        self,
        task: _Task,
        record: dict[str, Any],
        chosen: tuple[Named, TableMatch],
        writing: bool,
        at: dict[str, Any],
    ) -> None:
        """A dataset matched to dbt's nodes: an output ``loads`` a source and is D-u's unknown for
        anything dbt builds, an input ``consumes`` what it matched, and a name several relations
        end with is D-m's unknown."""
        table, found = chosen
        name = ".".join(table.parts)
        pieces = self._pieces(record, found.partial)
        if not pieces:
            return
        task.touches = True
        if found.several:
            shown = ", ".join(r.removeprefix("relation:") for r in found.several[:_SEVERAL_SHOWN])
            more = len(found.several) - _SEVERAL_SHOWN
            reason = (
                f"the table name {name!r} is the end of {len(found.several)} relations' names, "
                f"{shown}" + (f", and {more} more" if more > 0 else "")
            )
            task.unknowns.append({**at, "category": "not_literal", "reason": reason})
            return
        if not writing:
            for target in found.nodes:
                task.edges += [_Edge(EdgeKind.CONSUMES, target, e, READS) for e in pieces]
            return
        sources = [n for n in found.nodes if self.graph.nodes[n].kind is NodeKind.SOURCE]
        for source in sources:
            task.edges += [_Edge(EdgeKind.LOADS, source, e, LOADS) for e in pieces]
        builders = [n for n in found.nodes if n not in sources]
        if builders:
            is_it = "ends the name of" if found.partial else "is"
            reason = (
                f"its output, {name}, {is_it} the table dbt builds for "
                f"{', '.join(builders[:_SEVERAL_SHOWN])}, so the job writes over it"
            )
            task.unknowns.append({**at, "category": "dbt_table", "reason": reason})

    def _pieces(self, record: dict[str, Any], partial: bool) -> list[Evidence]:
        """A dataset's evidence: for each file and kind of event that showed it, the newest such
        event's line and time. A run shows it (``observed``), a job event declares it, and a name
        matched in part is ``heuristic``."""
        pieces = []
        for seen in objects(record.get("evidence")):
            if not placed(seen) or seen.get("kind") not in (_RUN, _JOB):
                continue
            if partial:
                confidence = Confidence.HEURISTIC
            elif seen["kind"] == _RUN:
                confidence = Confidence.OBSERVED
            else:
                confidence = Confidence.DECLARED
            path = self._path(seen["file"])
            line = max(seen["line"] - 1, 0)
            sha256 = self.hashes.get(seen["file"])
            time = seen.get("time")
            pieces.append(
                Evidence(
                    Origin.OPENLINEAGE,
                    confidence,
                    ArtifactVersion(
                        path,
                        sha256 if isinstance(sha256, str) else None,
                        time if isinstance(time, str) and len(time) <= 64 else None,
                    ),
                    Location(path, line, 0, line, 0),
                )
            )
        return pieces


def _counted_notes(task: _Task) -> list[str]:
    """What a task's datasets name that is not linked, counted, as the mapping note says."""
    notes = []
    if task.paths:
        notes.append(
            f"{_of_its(task.paths)} a file's path, with no symlink to a table, so it names no "
            "table dbt reads"
            if task.paths == 1
            else f"{_of_its(task.paths)} files' paths, with no symlinks to tables, so they name "
            "no table dbt reads"
        )
    if task.others:
        count = sum(task.others.values())
        shown = ", ".join(sorted(task.others)[:_NAMESPACES_NOTED])
        more = len(task.others) - _NAMESPACES_NOTED
        notes.append(
            f"{_of_its(count)} in a namespace that names no table dbt reads ({shown}"
            + (f", and {more} more" if more > 0 else "")
            + f"), so {'it is' if count == 1 else 'they are'} not matched"
        )
    if task.unmatched:
        notes.append(
            "1 of its datasets matches no dbt relation, so it is not linked"
            if task.unmatched == 1
            else f"{task.unmatched} of its datasets match no dbt relation, so they are not linked"
        )
    task.paths, task.others, task.unmatched = 0, {}, 0
    return notes


def _of_its(count: int) -> str:
    return f"{count} of its datasets {'is' if count == 1 else 'are'}"


def _files(record: dict[str, Any]) -> list[str]:
    """The files a job's events are in."""
    return [f["file"] for f in objects(record.get("files")) if _named(f.get("file"))]


def _first_seen(record: dict[str, Any]) -> dict[str, Any] | None:
    for seen in objects(record.get("evidence")):
        if placed(seen):
            return {"file": seen["file"], "line": seen["line"]}
    return None


def _root(record: dict[str, Any]) -> tuple[str, str] | None:
    root = record.get("root")
    if isinstance(root, list) and len(root) == 2 and all(_named(part) for part in root):
        return root[0], root[1]
    return None


def _subkind(job_type: str | None) -> str:
    """A root's subkind: its ``jobType.jobType``, lowercased, or else ``job``."""
    if not isinstance(job_type, str):
        return "job"
    value = job_type.strip().lower()
    return value if _SUBKIND.fullmatch(value) else "job"


def _named(value: Any) -> bool:
    """A name that can be shown."""
    return isinstance(value, str) and 0 < len(value) <= MAX_NAME


def _count(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _well_formed(record: dict[str, Any]) -> bool:
    """A job from the child process that says what names it and where it is."""
    return _named(record.get("namespace")) and _named(record.get("name")) and placed(record)
