"""What a read of the Meltano projects adds to a graph, and its summary (task 11.5).

A read is JSON from the reader's child process (``scan_meltano``), so its shape is checked here
before anything from it is used. What the reader adds is composed on top of the indexed graph and
taken out again whole: nodes with the tool ``meltano``, and unknowns from the origin ``meltano``.

What becomes what is the mapping note's (design_next_phase section 7.1, Phase 11):

- **A job** is ``meltano:<project>/job/<job>``, subkind ``job``, with the ``interval`` of each
  schedule that runs it as its ``cron`` (L2). Each block is a task in it,
  ``meltano:<project>/job/<job>.<extractor>-to-<loader>``, subkind ``extract_load``, or
  ``….<plugin>:<command>``, subkind ``command``, and each block is ``task_depends_on`` the one
  before it, ``declared``, as the job runs them in order.
- **A schedule in Meltano's older form** is ``meltano:<project>/schedule/<schedule>``, subkind
  ``schedule``, with its extractor and loader as its one task.
- **An extractor that no job or schedule runs** is D-af's: a task of
  ``meltano:<project>/plugins``, subkind ``project``, paired with the project's one loader,
  ``heuristic``; with several loaders, an unknown on that pipeline that names them.
- **A block's stream** ``loads`` the dbt source on the table its loader writes it to: ``inferred``
  when ``meltano.yml``, a lock file or a catalog gives its schema and name (D-aa), ``heuristic``
  when the Hub or a default does, or the table alone matches. A stream into a dbt model's table is
  D-u's unknown, and a name that several relations end with D-m's.
- **A wildcard selection** with no catalog read loads every dbt source in the loader's schema that
  no stream of Meltano's names, ``heuristic`` (D-ab): not one another block loads, nor one on a
  table an extractor's stream would have, which no job runs (LP-8c3m).
- **A dbt utility's command** ``orchestrates`` each dbt node it runs, as a DAG's dbt command does;
  another dbt project is ``remote_manifest``. Any other plugin's command is counted, not read.
- **In the graph** is a pipeline with a task that runs dbt, or loads or writes a dbt node's
  relation, with all its tasks. Any other is counted as unlinked, with what it did not read.
- **The annotation file:** a task it declares for ``tool: meltano`` is linked as declared, and
  answers its own unknowns; what it acknowledges answers the unknowns it names.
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
    MELTANO,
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

MELTANO_ORIGINS = frozenset({Origin.MELTANO})
NOT_READ = "the Meltano projects were not read"
LOADS = "loads, with Meltano"
FROM_THE_CATALOG = "loads a table the tap's catalog names, with Meltano"
SUBKINDS = frozenset({"job", "schedule", "project"})
TASK_SUBKINDS = frozenset({"extract_load", "command"})
_CONFIDENCES = frozenset({"inferred", "heuristic"})
# A read cannot make the summary list more problems than this
_MAX_PROBLEMS = 100
# Relations named in an unknown about several of them, and crons kept on one pipeline
_SEVERAL_SHOWN = 3
_MAX_LISTED = 50


def unlink_meltano(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph as it was indexed."""
    finish(unlink_in_steps(graph, MELTANO, MELTANO_ORIGINS))
    graph.readers.pop(MELTANO, None)


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from Meltano, so nobody reads that as "nothing loads it"."""
    unlink_meltano(graph)
    graph.readers[MELTANO] = ReaderSummary(tool=MELTANO, analysed=False, reason=reason)


def link_meltano(graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
    """Replace the graph's Meltano part with this read's. See ``scan_meltano``."""
    return finish(link_meltano_in_steps(graph, scan))


def link_meltano_in_steps(
    graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
) -> Steps[ReaderSummary]:
    """``link_meltano``, a step at a time (``Reader.link_in_steps``)."""
    graph.readers.pop(MELTANO, None)
    if reading is not None:
        graph.readers[MELTANO] = ReaderSummary(tool=MELTANO, analysed=False, reason=reading)
    yield from unlink_in_steps(graph, MELTANO, MELTANO_ORIGINS)
    linker = _Linker(graph, scan)
    yield from linker.run()
    yield
    files = scan.get("files") if isinstance(scan.get("files"), dict) else {}
    found = len(strings(files.get("projects")))
    paths = tuple(strings(scan.get("paths")))
    analysed, reason = True, None
    if linker.declared or linker.pipelines:
        pass  # pipelines were found, or the annotation file declares some
    elif not found and paths == (WORKSPACE,):
        reason = "no Meltano projects found in the workspace"
    elif not found:
        analysed = False
        reason = (
            f"no Meltano projects were found in {', '.join(paths) or 'the folders set'}; "
            "set lineagePilot.meltano.paths if they are elsewhere"
        )
    else:
        reason = "no jobs, schedules or extractors found in the Meltano projects"
    ours = [n for n in graph.nodes.values() if n.tool == MELTANO]
    summary = ReaderSummary(
        tool=MELTANO,
        analysed=analysed,
        reason=reason,
        paths=paths,
        files=len(keys(scan.get("hashes"))),
        pipelines=sum(n.kind is NodeKind.PIPELINE for n in ours),
        tasks=sum(n.kind is NodeKind.TASK for n in ours),
        links=links_to_dbt(graph, ours),
        unknowns=sum(1 for u in graph.unresolved if is_from(u, MELTANO, MELTANO_ORIGINS)),
        opaque_tasks=linker.opaque,
        unlinked=linker.unlinked,
        problems=tuple(strings(scan.get("problems"))[:_MAX_PROBLEMS]),
    )
    graph.readers[MELTANO] = summary
    return summary


@dataclass
class _Edge:
    source: str
    confidence: str
    how: str
    at: dict[str, Any]


@dataclass
class _Task:
    """A block, matched to dbt's nodes."""

    record: dict[str, Any]
    edges: list[_Edge] = field(default_factory=list)
    unknowns: list[dict[str, Any]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    runs: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class _Plan:
    """One pipeline, matched before anything is added: whether it is in the graph depends on all
    of it, and D-ab on every pipeline's."""

    record: dict[str, Any]
    node_id: str
    tasks: list[_Task] = field(default_factory=list)
    unknowns: list[dict[str, Any]] = field(default_factory=list)
    pending: list[tuple[_Task, dict[str, Any]]] = field(default_factory=list)
    touches: bool = False
    opaque: int = 0
    # The dbt sources on the tables of streams it may load, whose loader is not known
    probed: set[str] = field(default_factory=set)


class _Linker(PipelineLinker):
    tool = MELTANO
    origin = Origin.MELTANO
    how = "dbt, through Meltano"

    def __init__(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> None:
        super().__init__(graph, scan)
        self.pipelines = 0
        self._schemas: dict[str, list[tuple[str, str]]] | None = None

    def run(self) -> Steps[None]:
        count = scan_count(self.scan.get("opaque"))
        self.opaque += count
        plans: list[_Plan] = []
        for record in each(self.scan.get("pipelines")):
            yield
            plan = self._plan(record)
            if plan is not None:
                self.pipelines += 1
                plans.append(plan)
        named = {e.source for plan in plans for t in plan.tasks for e in t.edges}
        named |= {source for plan in plans for source in plan.probed}
        for plan in plans:
            yield
            for task, pending in plan.pending:
                self._all_tables(task, pending, named)
        for plan in plans:
            yield
            if plan.touches or any(t.edges or t.runs for t in plan.tasks):
                yield from self._add(plan)
            else:
                self.unlinked += 1
                # What it did not read is counted too (LP-4dz6)
                self.opaque += plan.opaque + len(plan.unknowns)
                self.opaque += sum(1 for t in plan.tasks if t.unknowns and not t.edges)
        for record in each(self.scan.get("unknowns")):
            yield
            if placed(record) and record.get("category") in CATEGORIES:
                self._unknown(record, f"{MELTANO}:{self._path(record['file'])}")
        for annotation in self.annotations:
            yield
            self._annotation(annotation)

    # Matching, before anything is added

    def _plan(self, record: dict[str, Any]) -> _Plan | None:
        names = strings(record.get("names"))
        if not (
            placed(record)
            and len(names) == len(record.get("names") or ())
            and 2 <= len(names) <= 3
            and all(0 < len(n) <= MAX_NAME for n in names)
            and record.get("subkind") in SUBKINDS
        ):
            return None
        plan = _Plan(record, pipeline_node_id(MELTANO, *names))
        plan.unknowns += _unknowns(record.get("unknowns"))
        for parts in record.get("probes") or ():
            self._probe(plan, parts)
        for task in objects(record.get("tasks")):
            if placed(task) and _named(task.get("key")) and task.get("subkind") in TASK_SUBKINDS:
                plan.tasks.append(self._task(plan, task))
        return plan

    def _probe(self, plan: _Plan, parts: Any) -> None:
        """A table that may be loaded: when it is a dbt node's, its pipeline is in the graph, so
        its unknown is seen where it matters, and a source's is named, for D-ab."""
        if not isinstance(parts, list) or not all(p is None or _named(p) for p in parts):
            return
        if not parts or not isinstance(parts[-1], str):
            return
        found = self.references.match(parts, True)
        if found.nodes or found.several:
            plan.touches = True
        plan.probed.update(n for n in found.nodes if self.graph.nodes[n].kind is NodeKind.SOURCE)

    def _task(self, plan: _Plan, record: dict[str, Any]) -> _Task:
        task = _Task(record)
        task.unknowns += _unknowns(record.get("unknowns"))
        task.notes += strings(record.get("notes"))
        task.runs += [link for link in objects(record.get("runs")) if placed(link)]
        if record.get("opaque") is True:
            plan.opaque += 1
        for parts in record.get("probes") or ():
            self._probe(plan, parts)
        for stream in objects(record.get("streams")):
            parts = stream.get("parts")
            if not placed(stream) or not isinstance(parts, list) or not 2 <= len(parts) <= 3:
                continue
            if not all(p is None or _named(p) for p in parts) or not _named(parts[-1]):
                continue
            confidence = stream.get("confidence")
            confidence = confidence if confidence in _CONFIDENCES else "heuristic"
            self._table(plan, task, parts, confidence, stream)
        for pending in objects(record.get("all_tables")):
            if placed(pending) and _named(pending.get("schema")):
                plan.pending.append((task, pending))
        return task

    def _table(
        self,
        plan: _Plan,
        task: _Task,
        parts: list[str | None],
        confidence: str,
        stream: dict[str, Any],
    ) -> None:
        """A stream's table, matched to dbt's: a source's is ``loads``, a model's is D-u's
        unknown, and several relations' is D-m's."""
        at = {"file": stream["file"], "line": stream["line"]}
        for note in strings(stream.get("notes")):
            if note not in task.notes:
                task.notes.append(note)
        found = self.references.match(parts, True)
        if not found.nodes and not found.several and len(parts) == 3 and parts[0]:
            # A database other than the manifest's: the schema and table alone, as a guess
            found = self.references.match(parts[1:], True)
            confidence = "heuristic"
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
        if parts[-2] is None:  # a table alone, with no schema (D-aa)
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
                f"{', '.join(builders[:_SEVERAL_SHOWN])}, so Meltano would write over it"
            )
            task.unknowns.append({**at, "category": "dbt_table", "reason": reason})

    def _all_tables(self, task: _Task, pending: dict[str, Any], named: set[str]) -> None:
        """D-ab: every dbt source in the schema that no stream of Meltano's names, less the tables
        the selection excludes."""
        excluded = {
            normalise_identifier(t, self.graph.adapter_type) for t in strings(pending.get("except"))
        }
        at = {"file": pending["file"], "line": pending["line"]}
        for identifier, source in self._sources_in(pending["schema"]):
            if source in named or identifier in excluded:
                continue
            task.edges.append(_Edge(source, "heuristic", FROM_THE_CATALOG, at))
        for note in strings(pending.get("notes")):
            if note not in task.notes:
                task.notes.append(note)
        why = (
            pending.get("why")
            if isinstance(pending.get("why"), str)
            else "it selects by a wildcard"
        )
        note = (
            f"{why}: it is taken to load every dbt source in {pending['schema']} that no other "
            "stream of Meltano's names"
        )
        if note not in task.notes:
            task.notes.append(note)

    def _sources_in(self, schema: str) -> list[tuple[str, str]]:
        """The dbt sources whose relations are in a schema: each one's table and ID."""
        if self._schemas is None:
            self._schemas = {}
            for node in self.graph.nodes.values():
                if node.kind is not NodeKind.SOURCE or not node.relation_id:
                    continue
                parts = node.relation_id.removeprefix("relation:").split(".")
                if len(parts) >= 2:
                    self._schemas.setdefault(parts[-2], []).append((parts[-1], node.id))
        wanted = normalise_identifier(schema, self.graph.adapter_type)
        return self._schemas.get(wanted, [])

    # Adding what is in the graph

    def _add(self, plan: _Plan) -> Steps[None]:
        pipeline = self._pipeline_node(plan)
        # What its blocks did not read is counted, in the graph or not
        self.opaque += plan.opaque
        for unknown in plan.unknowns:
            self._unknown(unknown, pipeline.id, pipeline)
        nodes: dict[str, Node] = {}
        for task in plan.tasks:
            yield
            node = nodes[task.record["key"]] = self._task_node(pipeline, task)
            context = {"task": task.record["key"]}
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
        for order in objects(plan.record.get("order")):
            if not placed(order):
                continue
            before = nodes.get(order.get("from"))  # type: ignore[arg-type]
            after = nodes.get(order.get("to"))  # type: ignore[arg-type]
            if before is not None and after is not None and before is not after:
                self.graph.add_edge(
                    EdgeKind.TASK_DEPENDS_ON,
                    before.id,
                    after.id,
                    self._evidence(order, "declared"),
                    transformation="runs after it in the job",
                )

    def _pipeline_node(self, plan: _Plan) -> Node:
        record = plan.record
        existing = self.graph.nodes.get(plan.node_id)
        if existing is not None:
            return existing
        notes = [clip(n) for n in strings(record.get("notes"))]
        crons = [clip(c) for c in strings(record.get("crons"))[:_MAX_LISTED]]
        properties: dict[str, Any] = {
            "pipeline": pipeline_property(plan.node_id),
            "line": max(record["line"] - 1, 0),
            "col": 0,
            "notes": list(dict.fromkeys(notes))[:NOTES_KEPT],
        }
        if crons:
            properties["cron"] = crons[0] if len(crons) == 1 else crons
        environment = record.get("environment")
        if _named(environment):
            properties["environment"] = clip(environment)
        name = record.get("name")
        return self.graph.add_node(
            Node(
                id=plan.node_id,
                kind=NodeKind.PIPELINE,
                name=name if _named(name) else pipeline_property(plan.node_id),
                tool=MELTANO,
                subkind=record["subkind"],
                file_path=self._path(record["file"]),
                config_paths=[self._path(p) for p in strings(record.get("config_paths"))],
                properties=properties,
            )
        )

    def _task_node(self, pipeline: Node, task: _Task) -> Node:
        record = task.record
        node_id = task_node_id(pipeline.id, record["key"])
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        node = self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.TASK,
                name=record["key"],
                tool=MELTANO,
                subkind=record["subkind"],
                file_path=self._path(record["file"]),
                config_paths=list(pipeline.config_paths),
                properties={
                    "pipeline": pipeline.properties["pipeline"],
                    "operator": None,
                    "line": max(record["line"] - 1, 0),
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


def scan_count(value: Any) -> int:
    """A count from the child process, or 0."""
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else 0
