"""What a read of the dlt pipelines adds to a graph, and its summary (task 11.4).

A read is JSON from the reader's child process (``scan_dlt``), so its shape is checked here before
anything from it is used. What the reader adds is composed on top of the indexed graph and taken
out again whole: nodes with the tool ``dlt``, and unknowns from ``dlt_static``.

What becomes what is the mapping note's (design_next_phase section 7.1, Phase 11):

- **A pipeline** is ``dlt:<pipeline_name>``, subkind ``pipeline``: made by ``dlt.pipeline``, and
  one for every call with its name. One whose name is not known is named by its file's path.
- **A resource** that it runs is a task, ``dlt:<pipeline_name>.<resource>``, subkind
  ``resource``. It ``loads`` each dbt source whose table it fills: its dataset and table, matched
  as D-aa says, ``inferred`` when the code gives both and ``heuristic`` when a default or the
  configuration gives the dataset; a source on one of its child tables, ``<table>__<child>``,
  ``heuristic``, unless ``max_table_nesting`` is below the depth of the child (D-ac). A table that
  is a dbt model's is no edge, and an unknown that names the model (D-u, D-z); a name that several
  relations end with is an unknown too (D-m).
- **A pipeline with ``dev_mode``** loads each run into a dataset of its own, which no dbt source
  reads: it is an unknown, and its tables load nothing. It is in the graph when one of its
  tables' names ends a dbt relation's, so the unknown is seen where it may matter.
- **``sql_database`` with no ``table_names``** loads every dbt source in its dataset that nothing
  else of dlt's loads by name, ``heuristic``, with a note that its tables come from the database
  (D-ab).
- **dlt's own tables**, ``_dlt_loads``, ``_dlt_version`` and ``_dlt_pipeline_state``: a source
  on one is loaded by the pipeline's ``dlt:<pipeline_name>._dlt`` task, subkind ``dlt_tables``,
  which is made only then (D-ac).
- **dlt's dbt runner** is a task, ``dlt:<pipeline_name>.dbt:<folder>``, subkind
  ``dbt_package``. It ``orchestrates`` each dbt node its commands run, as a DAG's dbt command does;
  a project cloned from Git, or another one, is ``remote_manifest``.
- **In the graph** is a pipeline with a task that runs dbt, or loads or writes a dbt node's
  relation, with all its tasks. Any other is counted as unlinked, with what it did not read.
- **The annotation file:** a task it declares for ``tool: dlt`` is linked as declared, and answers
  its own unknowns; what it acknowledges answers the unknowns it names.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.graph.ids import (
    normalise_identifier,
    pipeline_node_id,
    pipeline_property,
    task_node_id,
)
from lineagepilot_core.graph.model import (
    DLT,
    EdgeKind,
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
from lineagepilot_core.readers.common.scan_file import each, keys, objects, strings
from lineagepilot_core.readers.common.summary import clip, links_to_dbt
from lineagepilot_core.steps import Steps, finish

DLT_ORIGINS = frozenset({Origin.DLT_STATIC})
NOT_READ = "the dlt pipelines were not read"
LOADS = "loads, with dlt"
CHILD = "loads a child table of its resource's, with dlt"
OWN = "loads one of dlt's own tables"
FROM_THE_DATABASE = "loads a table the database has, with dlt"
# A read cannot make the summary list more problems than this
_MAX_PROBLEMS = 100
# Relations named in an unknown about several of them
_SEVERAL_SHOWN = 3
_DLT_TASK = "_dlt"


def unlink_dlt(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph as it was indexed."""
    finish(unlink_in_steps(graph, DLT, DLT_ORIGINS))
    graph.readers.pop(DLT, None)


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from dlt, so nobody reads that as "nothing loads it"."""
    unlink_dlt(graph)
    graph.readers[DLT] = ReaderSummary(tool=DLT, analysed=False, reason=reason)


def link_dlt(graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
    """Replace the graph's dlt part with this read's. See ``scan_dlt``."""
    return finish(link_dlt_in_steps(graph, scan))


def link_dlt_in_steps(
    graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
) -> Steps[ReaderSummary]:
    """``link_dlt``, a step at a time (``Reader.link_in_steps``)."""
    graph.readers.pop(DLT, None)
    if reading is not None:
        graph.readers[DLT] = ReaderSummary(tool=DLT, analysed=False, reason=reading)
    yield from unlink_in_steps(graph, DLT, DLT_ORIGINS)
    linker = _Linker(graph, scan)
    yield from linker.run()
    yield
    files = scan.get("files") if isinstance(scan.get("files"), dict) else {}
    found = len(strings(files.get("python")))
    paths = tuple(strings(scan.get("paths")))
    analysed, reason = True, None
    if linker.declared or linker.pipelines:
        pass  # pipelines were found, or the annotation file declares some
    elif not found and paths == (WORKSPACE,):
        reason = "no dlt pipelines found in the workspace"
    elif not found:
        analysed = False
        reason = (
            f"no dlt pipelines were found in {', '.join(paths) or 'the folders set'}; "
            "set lineagePilot.dlt.paths if they are elsewhere"
        )
    else:
        reason = "no dlt pipelines found in the files that import dlt"
    ours = [n for n in graph.nodes.values() if n.tool == DLT]
    summary = ReaderSummary(
        tool=DLT,
        analysed=analysed,
        reason=reason,
        paths=paths,
        files=len(keys(scan.get("hashes"))),
        pipelines=sum(n.kind is NodeKind.PIPELINE for n in ours),
        tasks=sum(n.kind is NodeKind.TASK for n in ours),
        links=links_to_dbt(graph, ours),
        unknowns=sum(1 for u in graph.unresolved if is_from(u, DLT, DLT_ORIGINS)),
        opaque_tasks=linker.opaque,
        unlinked=linker.unlinked,
        problems=tuple(strings(scan.get("problems"))[:_MAX_PROBLEMS]),
    )
    graph.readers[DLT] = summary
    return summary


@dataclass
class _Edge:
    source: str
    confidence: str
    how: str
    at: dict[str, Any]
    by_name: bool = True


@dataclass
class _Task:
    """A task of a pipeline, as its runs make it."""

    name: str
    subkind: str
    file: str
    line: int
    edges: list[_Edge] = field(default_factory=list)
    runs: list[dict[str, Any]] = field(default_factory=list)  # a dbt runner's commands
    unknowns: list[dict[str, Any]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


@dataclass
class _AllTables:
    """A source whose tables are known only when it runs, waiting for what else loads by name
    (D-ab)."""

    task: _Task
    dataset: str
    quoted: bool
    at: dict[str, Any]
    why: str


@dataclass
class _Plan:
    """One pipeline, matched to dbt's nodes before anything is added: whether it is in the graph
    depends on all of it, and D-ab on every pipeline's."""

    record: dict[str, Any]
    tasks: dict[str, _Task] = field(default_factory=dict)
    unknowns: list[dict[str, Any]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    pending: list[_AllTables] = field(default_factory=list)
    touches: bool = False
    opaque: int = 0

    def task(self, name: str, subkind: str, at: dict[str, Any]) -> _Task:
        if name not in self.tasks:
            self.tasks[name] = _Task(name, subkind, at["file"], at["line"])
        return self.tasks[name]


class _Linker(PipelineLinker):
    tool = DLT
    origin = Origin.DLT_STATIC
    how = "dbt, through dlt"

    def __init__(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> None:
        super().__init__(graph, scan)
        self.pipelines = 0
        self._schemas: dict[tuple[str, bool], list[tuple[str, str]]] | None = None

    def run(self) -> Steps[None]:
        plans: list[_Plan] = []
        for record in each(self.scan.get("pipelines")):
            yield
            if _well_formed(record):
                self.pipelines += 1
                plans.append(self._plan(record))
        named = {e.source for plan in plans for t in plan.tasks.values() for e in t.edges}
        for plan in plans:
            yield
            for pending in plan.pending:
                self._all_tables(plan, pending, named)
        for plan in plans:
            yield
            if plan.touches or any(t.edges or t.runs for t in plan.tasks.values()):
                yield from self._add(plan)
            else:
                self.unlinked += 1
                # What its runs did not read is counted too (LP-4dz6)
                self.opaque += plan.opaque + sum(
                    1 for t in plan.tasks.values() if t.unknowns and not t.edges
                )
        for record in each(self.scan.get("unknowns")):
            yield
            if placed(record) and record.get("category") in CATEGORIES:
                self._unknown(record, f"{DLT}:{self._path(record['file'])}")
        for annotation in self.annotations:
            yield
            self._annotation(annotation)

    # Matching, before anything is added

    def _plan(self, record: dict[str, Any]) -> _Plan:
        plan = _Plan(record)
        plan.unknowns += _unknowns(record.get("unknowns"))
        for run in objects(record.get("runs")):
            if placed(run):
                self._run(plan, run)
        for runner in objects(record.get("runners")):
            if placed(runner):
                self._runner(plan, runner)
        return plan

    def _run(self, plan: _Plan, run: dict[str, Any]) -> None:
        plan.unknowns += _unknowns(run.get("unknowns"))
        plan.opaque += run["opaque"] if _count(run.get("opaque")) else 0
        notes = strings(run.get("notes"))
        plan.notes += [n for n in notes if n not in plan.notes]
        heuristic = run.get("uncalled") is True
        # A dataset of its own on each run: none that dbt reads, so its tables are only named
        dev_mode = run.get("dev_mode") is True
        unlinked = run.get("unlinked") if isinstance(run.get("unlinked"), str) else None
        quoted = run.get("case_sensitive") is True
        separator = run.get("separator") if isinstance(run.get("separator"), str) else "__"
        datasets: dict[str, str] = {}
        for out in objects(run.get("resources")):
            if not placed(out):
                continue
            at = {"file": out["file"], "line": out["line"]}
            name = out.get("resource")
            unknowns = _unknowns(out.get("unknowns"))
            if not _named(name):
                plan.unknowns += unknowns
                plan.opaque += 1
                continue
            task = plan.task(name, "resource", at)
            task.unknowns += unknowns
            task.notes += [n for n in strings(out.get("notes")) if n not in task.notes]
            dataset = out.get("dataset") if _named(out.get("dataset")) else None
            for note in strings(out.get("dataset_notes")):
                if note not in task.notes:
                    task.notes.append(note)
            if unlinked:
                if unlinked not in task.notes:
                    task.notes.append(unlinked)
                continue
            confidence = out.get("confidence")
            sure = dataset is not None and confidence in ("declared", "inferred") and not heuristic
            if dataset is not None:
                datasets.setdefault(dataset, "inferred" if sure else "heuristic")
            if isinstance(out.get("all_tables"), str):
                task.subkind = "resource"
                if dataset is None:
                    why = f"{out['all_tables']}, and its dataset is not known"
                    task.unknowns.append({**at, "category": "not_literal", "reason": why})
                    continue
                plan.pending.append(_AllTables(task, dataset, quoted, at, out["all_tables"]))
                continue
            table = out.get("table")
            if not _named(table):
                continue
            if dev_mode:
                found = self.references.match([None, table], True, quoted)
                plan.touches = plan.touches or bool(found.nodes or found.several)
                continue
            self._table(
                plan, task, [dataset, table], "inferred" if sure else "heuristic", quoted, at
            )
            if dataset is not None:
                self._children(task, dataset, table, separator, out, quoted, at)
        if unlinked:
            return
        for name in strings(run.get("dlt_tables")):
            for dataset, confidence in datasets.items():
                found = self.references.match([dataset, name], True, quoted)
                sources = [n for n in found.nodes if self.graph.nodes[n].kind is NodeKind.SOURCE]
                if sources:
                    task = plan.task(_DLT_TASK, "dlt_tables", run)
                    for source in sources:
                        task.edges.append(_Edge(source, confidence, OWN, run))

    def _table(
        self,
        plan: _Plan,
        task: _Task,
        parts: list[str | None],
        confidence: str,
        quoted: bool,
        at: dict[str, Any],
    ) -> None:
        """A resource's table, matched to dbt's: a source's is ``loads``, a model's is D-u's
        unknown, and several relations' is D-m's."""
        found = self.references.match(parts, True, quoted)
        name = ".".join(p for p in parts if p)
        if found.several:
            plan.touches = True
            shown = ", ".join(r.removeprefix("relation:") for r in found.several[:_SEVERAL_SHOWN])
            more = len(found.several) - _SEVERAL_SHOWN
            reason = (
                f"the table name {name!r} is the end of {len(found.several)} relations' names, "
                f"{shown}" + (f", and {more} more" if more > 0 else "")
            )
            task.unknowns.append({**at, "category": "not_literal", "reason": reason})
            return
        if parts[0] is None:  # a table alone, with no schema (D-aa)
            confidence = "heuristic"
        sources = [n for n in found.nodes if self.graph.nodes[n].kind is NodeKind.SOURCE]
        for source in sources:
            task.edges.append(_Edge(source, confidence, LOADS, at))
        builders = [n for n in found.nodes if n not in sources]
        if builders:
            plan.touches = True
            is_it = "ends the name of" if found.partial else "is"
            reason = (
                f"its table, {name}, {is_it} the table dbt builds for "
                f"{', '.join(builders[:_SEVERAL_SHOWN])}, so dlt would write over it"
            )
            task.unknowns.append({**at, "category": "dbt_table", "reason": reason})

    def _children(
        self,
        task: _Task,
        dataset: str,
        table: str,
        separator: str,
        out: dict[str, Any],
        quoted: bool,
        at: dict[str, Any],
    ) -> None:
        """The dbt sources on a resource's child tables, ``<table>__<child>``, in its dataset,
        that ``max_table_nesting`` lets dlt make (D-ac)."""
        adapter = self.graph.adapter_type
        base = normalise_identifier(table, adapter, quoted)
        between = normalise_identifier(separator, adapter, quoted)
        nesting = out.get("max_table_nesting")
        nesting = nesting if _count(nesting) else None
        for identifier, source in self._sources_in(dataset, quoted):
            if not identifier.startswith(base + between):
                continue
            depth = identifier[len(base) :].count(between)
            if nesting is not None and nesting < depth:
                continue
            task.edges.append(_Edge(source, "heuristic", CHILD, at))
            note = (
                f"loads {identifier}, a child table dlt makes from its nested data, though the "
                "data's shape is not read"
            )
            if note not in task.notes:
                task.notes.append(note)

    def _all_tables(self, plan: _Plan, pending: _AllTables, named: set[str]) -> None:
        """A source whose tables are known only when it runs loads every dbt source in its
        dataset that nothing else of dlt's loads by name (D-ab)."""
        sources = [
            s for _, s in self._sources_in(pending.dataset, pending.quoted) if s not in named
        ]
        for source in sources:
            pending.task.edges.append(
                _Edge(source, "heuristic", FROM_THE_DATABASE, pending.at, by_name=False)
            )
        note = (
            f"{pending.why}: it is taken to load every dbt source in {pending.dataset} that "
            "nothing else of dlt's loads, as its tables come from the database"
        )
        if note not in pending.task.notes:
            pending.task.notes.append(note)

    def _sources_in(self, schema: str, quoted: bool) -> list[tuple[str, str]]:
        """The dbt sources whose relations are in a schema: each one's table and ID."""
        if self._schemas is None:
            self._schemas = {}
            for node in self.graph.nodes.values():
                if node.kind is not NodeKind.SOURCE or not node.relation_id:
                    continue
                parts = node.relation_id.removeprefix("relation:").split(".")
                if len(parts) >= 2:
                    key = (parts[-2], False)
                    self._schemas.setdefault(key, []).append((parts[-1], node.id))
        wanted = normalise_identifier(schema, self.graph.adapter_type, quoted)
        return self._schemas.get((wanted, False), [])

    def _runner(self, plan: _Plan, runner: dict[str, Any]) -> None:
        """dlt's dbt runner, as a task that runs dbt, or may."""
        folder = runner.get("folder") if _named(runner.get("folder")) else "package"
        task = plan.task(f"dbt:{folder}", "dbt_package", runner)
        task.unknowns += _unknowns(runner.get("unknowns"))
        task.runs += [link for link in objects(runner.get("runs")) if placed(link)]
        plan.touches = True

    # Adding what is in the graph

    def _add(self, plan: _Plan) -> Steps[None]:
        pipeline = self._pipeline_node(plan)
        # What its runs give that was not read is counted as a job's opaque task is, in the graph
        # or not
        self.opaque += plan.opaque
        for unknown in plan.unknowns:
            self._unknown(unknown, pipeline.id, pipeline)
        for task in plan.tasks.values():
            yield
            node = self._task_node(pipeline, task)
            context = {"task": task.name}
            for edge in task.edges:
                if edge.source in self.graph.nodes:
                    self.graph.add_edge(
                        EdgeKind.LOADS,
                        node.id,
                        edge.source,
                        self._evidence(edge.at, edge.confidence),
                        transformation=edge.how,
                    )
            for link in task.runs:
                self._runs(node, {**link, **context})
            for unknown in task.unknowns:
                self._unknown({**unknown, **context}, node.id, node)

    def _pipeline_node(self, plan: _Plan) -> Node:
        record = plan.record
        node_id = pipeline_node_id(DLT, record["key"])
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        notes = [clip(n) for n in [*strings(record.get("notes")), *plan.notes]]
        node = self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.PIPELINE,
                name=record["key"],
                tool=DLT,
                subkind="pipeline",
                file_path=self._path(record["file"]),
                config_paths=[self._path(p) for p in strings(record.get("config_paths"))],
                properties={
                    "pipeline": pipeline_property(node_id),
                    "line": max(record["line"] - 1, 0),
                    "col": 0,
                    "notes": list(dict.fromkeys(notes))[:NOTES_KEPT],
                },
            )
        )
        return node

    def _task_node(self, pipeline: Node, task: _Task) -> Node:
        node_id = task_node_id(pipeline.id, task.name)
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        node = self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.TASK,
                name=task.name,
                tool=DLT,
                subkind=task.subkind,
                file_path=self._path(task.file),
                config_paths=list(pipeline.config_paths),
                properties={
                    "pipeline": pipeline.properties["pipeline"],
                    "operator": None,
                    "line": max(task.line - 1, 0),
                    "col": 0,
                    "notes": [],
                },
            )
        )
        self._note(node, task.notes)
        return node


def _unknowns(value: Any) -> list[dict[str, Any]]:
    return [u for u in objects(value) if placed(u) and u.get("category") in CATEGORIES]


def _named(value: Any) -> bool:
    """A name that can be shown."""
    return isinstance(value, str) and 0 < len(value) <= MAX_NAME


def _count(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _well_formed(record: dict[str, Any]) -> bool:
    """A pipeline from the child process that says what names it and where it is."""
    return _named(record.get("key")) and placed(record)
