"""What a read of the Databricks bundles adds to a graph, and its summary (tasks 10.4 to 10.7).

A read is JSON from the reader's child process (``scan_databricks``), so its shape is checked here
before anything from it is used. What the reader adds is composed on top of the indexed graph and
taken out again whole: nodes with the tool ``databricks``, and unknowns from ``databricks_bundle``.

What becomes what is the mapping note's (design_next_phase section 7.1, D-n):

- **A job** is a pipeline, ``databricks:<bundle>/job/<job>``, subkind ``job``, with its schedule's
  cron (L2), its trigger, and the target it was read with in its properties.
- **A task** is a task in its job, ``databricks:<bundle>/job/<job>.<task_key>``, with its type as
  its subkind. Its files are the YAML that defines it and the SQL file or notebook it runs, so a
  change to either is a change to it (LP-t6w). Its ``depends_on`` is ``task_depends_on``. A
  ``dbt_task`` ``orchestrates`` the nodes each of its commands runs. A SQL file or notebook
  ``consumes`` each dbt node whose table it reads, and what it writes is ``loads`` for a source's
  table and ``orchestrates`` for anything dbt builds, as an Airflow SQL task's write is
  (``references.written``). A table's full name is ``inferred``, a partial name only one relation
  ends with ``heuristic``, and one several end with an unknown (D-q, D-m). A ``run_job_task`` is
  ``task_depends_on`` the job it runs, and a ``pipeline_task`` the pipeline.
- **A Spark Declarative Pipeline** is a pipeline, ``databricks:<bundle>/pipeline/<pipeline>``,
  subkind ``declarative_pipeline``.
- **A dataset it defines** is a task in it, ``databricks:<bundle>/pipeline/<pipeline>.<dataset>``,
  in the SQL or Python file that defines it. It ``loads`` the dbt source whose table it is, and
  ``consumes`` each dbt node whose table it reads, matched as a task's tables are. One that is a
  table dbt builds is an unknown that names what builds it, and no edge (D-u). A dataset that reads
  another of its pipeline's ``consumes`` it: data flows along it, so a change that reaches the first
  goes on to what the second loads, where ``task_depends_on`` would end it (LP-5d3).
- **What is in the graph:** a job that runs dbt, or reads or writes a dbt node's table, or runs a
  job or pipeline that is in the graph, with all its tasks and the order between them; and a
  pipeline with a dataset that does any of that, with all its datasets. Any other job or pipeline
  is counted as unlinked. A task that was not read and names dbt is in the graph, as an unknown.
  Any other whose code is not read is counted, not listed, whether or not its job is in the graph
  (LP-4dz6). A source file of an unlinked pipeline's that could not be read, or not whole, is an
  unknown all the same (G2): what it has to do with dbt is not known.
- **The annotation file:** a task it declares for ``tool: databricks`` is linked as declared, and
  answers its own unknowns; what it acknowledges answers the unknowns it names.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from lineagepilot_core.graph.ids import (
    pipeline_node_id,
    pipeline_property,
    task_node_id,
)
from lineagepilot_core.graph.model import (
    DATABRICKS,
    PIPELINE_KINDS,
    BundleRead,
    Edge,
    EdgeKind,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    ReaderSummary,
)
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.pipeline_linker import (
    LINKS,
    NOTES_KEPT,
    PipelineLinker,
    is_from,
    is_line,
    placed,
    unlink_in_steps,
)
from lineagepilot_core.readers.common.records import CATEGORIES, MAX_NAME
from lineagepilot_core.readers.common.references import TableMatch, written
from lineagepilot_core.readers.common.scan_file import each, keys, objects, strings
from lineagepilot_core.readers.common.summary import clip
from lineagepilot_core.steps import Steps, finish

DATABRICKS_ORIGINS = frozenset({Origin.DATABRICKS_BUNDLE})
NOT_READ = "the Databricks bundles were not read"
# What the review says a dbt task does to a node, and a SQL task to a table
HOW = "dbt, through Databricks"
READS = "reads, in Databricks SQL"
WRITES = "writes, in Databricks SQL"
# And what a pipeline's Python does to one
PYTHON_READS = "reads, in Databricks Python"
PYTHON_WRITES = "writes, in Databricks Python"
RUNS_JOB = "runs the job"
RUNS_PIPELINE = "runs the pipeline"
DECLARATIVE_PIPELINE = "declarative_pipeline"
# A read cannot make the summary list more problems than this
_MAX_PROBLEMS = 100
# Relations a partial name is said to be the end of
_SEVERAL_SHOWN = 3
# What an unknown about a file that could not be read, or not whole, is
_FILE_NOT_READ = frozenset({"syntax_error", "limit"})


def unlink_databricks(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph as it was indexed."""
    finish(unlink_in_steps(graph, DATABRICKS, DATABRICKS_ORIGINS))
    graph.readers.pop(DATABRICKS, None)


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from Databricks, so nobody reads that as "nothing runs
    it"."""
    unlink_databricks(graph)
    graph.readers[DATABRICKS] = ReaderSummary(tool=DATABRICKS, analysed=False, reason=reason)


def link_databricks(graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
    """Replace the graph's Databricks part with this read's. See ``scan_databricks``."""
    return finish(link_databricks_in_steps(graph, scan))


def link_databricks_in_steps(
    graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
) -> Steps[ReaderSummary]:
    """``link_databricks``, a step at a time (``Reader.link_in_steps``)."""
    graph.readers.pop(DATABRICKS, None)
    if reading is not None:
        graph.readers[DATABRICKS] = ReaderSummary(tool=DATABRICKS, analysed=False, reason=reading)
    yield from unlink_in_steps(graph, DATABRICKS, DATABRICKS_ORIGINS)
    linker = _Linker(graph, scan)
    yield from linker.run()
    yield
    files = scan.get("files") if isinstance(scan.get("files"), dict) else {}
    found = len(strings(files.get("bundles")))
    paths = tuple(strings(scan.get("paths")))
    analysed, reason = True, None
    if linker.declared:
        pass  # the annotation file declares Databricks tasks: they are linked, whatever was found
    elif not found and paths == (WORKSPACE,):
        reason = "no Databricks bundles found in the workspace"
    elif not found:
        analysed = False
        reason = (
            f"no Databricks bundles were found in {', '.join(paths) or 'the folders set'}; "
            "set lineagePilot.databricks.paths if they are elsewhere"
        )
    ours = [n for n in graph.nodes.values() if n.tool == DATABRICKS]
    summary = ReaderSummary(
        tool=DATABRICKS,
        analysed=analysed,
        reason=reason,
        paths=paths,
        files=len(keys(scan.get("hashes"))),
        pipelines=sum(n.kind is NodeKind.PIPELINE for n in ours),
        tasks=sum(n.kind is NodeKind.TASK for n in ours),
        links=sum(_to_dbt(graph, e) for n in ours for e in graph.out_edges(n.id, LINKS)),
        unknowns=sum(1 for u in graph.unresolved if is_from(u, DATABRICKS, DATABRICKS_ORIGINS)),
        opaque_tasks=linker.opaque,
        unlinked=linker.unlinked,
        problems=tuple(strings(scan.get("problems"))[:_MAX_PROBLEMS]),
        bundles=_bundles(ours),
    )
    graph.readers[DATABRICKS] = summary
    return summary


def _bundles(nodes: Iterable[Node]) -> tuple[BundleRead, ...]:
    """The bundles with a job or a pipeline in the graph, by name, each with its target (D-o)."""
    found: dict[str, list[Node]] = {}
    for node in nodes:
        if isinstance(name := node.properties.get("bundle"), str):
            found.setdefault(name, []).append(node)
    return tuple(
        BundleRead(
            name=name,
            target=found[name][0].properties.get("target"),
            reason=found[name][0].properties.get("no_target"),
            pipelines=frozenset(node.properties["pipeline"] for node in found[name]),
        )
        for name in sorted(found)
    )


def _to_dbt(graph: MetadataGraph, edge: Edge) -> bool:
    """Whether an edge is a link to dbt, not a dataset's to another of its pipeline's."""
    node = graph.nodes.get(edge.downstream)
    return node is None or node.kind not in PIPELINE_KINDS


class _Linker(PipelineLinker):
    tool = DATABRICKS
    origin = Origin.DATABRICKS_BUNDLE
    how = HOW

    def run(self) -> Steps[None]:
        # Which jobs and pipelines are in the graph: those that touch dbt, then the jobs that run
        # one of them
        touching: set[str] = set()
        runs: dict[str, set[str]] = {}
        for record in each(self.scan.get("pipelines")):
            yield
            for dataset in _datasets(record) if _well_formed(record) else ():
                yield
                if self._dataset_touches(dataset):
                    touching.add(_pipeline_id(record))
                    break
        for record in each(self.scan.get("jobs")):
            yield
            if not _well_formed(record):
                continue
            job_id = _job_id(record)
            if any(self._touches(task) for task in _tasks(record)):
                touching.add(job_id)
            runs[job_id] = {ran for task in _tasks(record) for ran, _ in _ran(record, task)}
        in_graph = set(touching)
        grew = True
        while grew:
            grew = False
            for job_id, called in runs.items():
                if job_id not in in_graph and called & in_graph:
                    in_graph.add(job_id)
                    grew = True
        pending: list[tuple[str, str, str, Evidence]] = []
        for record in each(self.scan.get("jobs")):
            yield
            if not _well_formed(record):
                continue
            if _job_id(record) in in_graph:
                pending += self._job(record)
            else:
                self.unlinked += 1
                self._count_not_read(record)
        for record in each(self.scan.get("pipelines")):
            yield
            if not _well_formed(record):
                continue
            if _pipeline_id(record) in in_graph:
                yield from self._pipeline(record)
            else:
                self.unlinked += 1
                self._files_not_read(record)
        for task_id, ran, how, evidence in pending:
            if ran in self.graph.nodes:
                self.graph.add_edge(
                    EdgeKind.TASK_DEPENDS_ON, task_id, ran, evidence, transformation=how
                )
        for record in each(self.scan.get("unknowns")):
            yield
            if placed(record) and record.get("category") in CATEGORIES:
                self._unknown(record, f"{DATABRICKS}:{self._path(record['file'])}")
        for annotation in self.annotations:
            yield
            self._annotation(annotation)

    # What touches dbt

    def _touches(self, task: dict[str, Any]) -> bool:
        """Whether a task runs dbt, or reads or writes a dbt node's table."""
        if task.get("dbt") is True:
            return True
        sql = task.get("sql")
        if not isinstance(sql, dict):
            return False
        for side, writing in (("reads", False), ("writes", True)):
            for table in _tables(sql.get(side)):
                found = self.references.match(table, writing)
                if found.nodes or found.several:
                    return True
        return False

    def _dataset_touches(self, dataset: dict[str, Any]) -> bool:
        """Whether a pipeline's dataset is a dbt node's table, or reads one."""
        tables = [(read, False) for read in _tables([r["table"] for r in _reads(dataset)])]
        tables += [(table, True) for table in _tables([dataset.get("table")])]
        for table, writing in tables:
            found = self.references.match(table, writing)
            if found.nodes or found.several:
                return True
        return False

    # Nodes

    def _job(self, record: dict[str, Any]) -> list[tuple[str, str, str, Evidence]]:
        """A job in the graph, all its tasks and the order between them. The edges to the jobs and
        pipelines its tasks run, which may come later, are given back."""
        job = self._resource_node(record, _job_id(record), "job")
        tasks = [t for t in _tasks(record) if _well_formed_task(t)]
        ids = {t["key"]: task_node_id(job.id, t["key"]) for t in tasks if t["key"]}
        pending = []
        for unknown in objects(record.get("unknowns")):
            if placed(unknown) and unknown.get("category") in CATEGORIES:
                self._unknown({**unknown, "job": record["key"]}, job.id, job)
        for task in tasks:
            if not task["key"]:
                self._unknown(
                    {
                        "category": "not_literal",
                        "reason": "a task has no task_key",
                        "file": task["file"],
                        "line": task["line"],
                        "job": record["key"],
                    },
                    job.id,
                    job,
                )
                continue
            node = self._task_node(job, task)
            context = {"job": record["key"], "task": task["key"]}
            if task.get("opaque") is True and node.id not in self.annotated:
                self.opaque += 1
            for link in objects(task.get("runs")):
                if placed(link):
                    self._runs(node, {**link, **context})
            if isinstance(task.get("sql"), dict):
                self._sql(node, task["sql"], context)
            for unknown in objects(task.get("unknowns")):
                if placed(unknown) and unknown.get("category") in CATEGORIES:
                    self._unknown({**unknown, **context}, node.id, node)
            for ran, how in _ran(record, task):
                pending.append((node.id, ran, how, self._evidence(task, "declared")))
                self._note(node, [f"{how} {ran}"])
        for task in tasks:
            downstream = ids.get(task["key"])
            for after in objects(task.get("depends_on")):
                upstream = ids.get(after.get("key")) if isinstance(after.get("key"), str) else None
                if downstream is None:
                    continue
                if upstream is None or not placed(after):
                    if placed(after):
                        self._unknown(
                            {
                                "category": "dependency",
                                "reason": f"it runs after {clip(str(after.get('key')))}, which is "
                                "not a task of the job",
                                "file": after["file"],
                                "line": after["line"],
                                "job": record["key"],
                                "task": task["key"],
                            },
                            downstream,
                            self.graph.nodes[downstream],
                        )
                    continue
                self.graph.add_edge(
                    EdgeKind.TASK_DEPENDS_ON,
                    upstream,
                    downstream,
                    self._evidence(after, "declared"),
                    transformation="depends_on",
                )
        return pending

    def _count_not_read(self, record: dict[str, Any]) -> None:
        """The tasks of a job that is not in the graph which were not read, or not whole. None
        names dbt, or the job would be in the graph, so they are counted, not listed, as those of
        an Airflow DAG that is left out are (LP-4dz6)."""
        for task in _tasks(record):
            if not _well_formed_task(task):
                continue
            unread = task.get("opaque") is True or bool(objects(task.get("unknowns")))
            if unread and task_node_id(_job_id(record), task["key"]) not in self.annotated:
                self.opaque += 1

    def _files_not_read(self, record: dict[str, Any]) -> None:
        """The source files of a pipeline that is not in the graph which could not be read."""
        for unknown in objects(record.get("unknowns")):
            if placed(unknown) and unknown.get("category") in _FILE_NOT_READ:
                pipeline = pipeline_property(_pipeline_id(record))
                subject = f"{DATABRICKS}:{self._path(unknown['file'])}"
                self._unknown({**unknown, "pipeline": pipeline}, subject)

    def _pipeline(self, record: dict[str, Any]) -> Steps[None]:
        """A Spark Declarative Pipeline in the graph, all its datasets, and which of them read
        which."""
        pipeline = self._resource_node(record, _pipeline_id(record), DECLARATIVE_PIPELINE)
        for unknown in objects(record.get("unknowns")):
            if placed(unknown) and unknown.get("category") in CATEGORIES:
                self._unknown({**unknown, "job": record["key"]}, pipeline.id, pipeline)
        nodes: dict[str, Node] = {}
        for dataset in _datasets(record):
            yield
            node = nodes[dataset["key"]] = self._dataset_node(pipeline, dataset)
            context = {"job": record["key"], "task": dataset["key"]}
            for unknown in objects(dataset.get("unknowns")):
                if placed(unknown) and unknown.get("category") in CATEGORIES:
                    self._unknown({**unknown, **context}, node.id, node)
            at = {"file": dataset["file"], "line": dataset["line"], **context}
            for table in _tables([dataset.get("table")]):
                self._defines(node, table, at, dataset.get("guessed") is True)
            for read in _reads(dataset):
                at = {"file": read["file"], "line": read["line"], **context}
                for table in _tables([read["table"]]):
                    self._table(node, table, False, at, read.get("guessed") is True)
        for dataset in _datasets(record):
            yield
            for after in objects(dataset.get("after")):
                read = nodes.get(after["key"]) if isinstance(after.get("key"), str) else None
                if read is not None and placed(after):
                    self.graph.add_edge(
                        EdgeKind.CONSUMES,
                        nodes[dataset["key"]].id,
                        read.id,
                        self._evidence(after, "inferred"),
                        transformation=_in_its_language(READS, after["file"]),
                    )

    def _dataset_node(self, pipeline: Node, dataset: dict[str, Any]) -> Node:
        node_id = task_node_id(pipeline.id, dataset["key"])
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        kind = dataset.get("type")
        return self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.TASK,
                name=dataset["key"],
                tool=DATABRICKS,
                subkind=kind if isinstance(kind, str) else None,
                file_path=self._path(dataset["file"]),
                # What its pipeline says places its tables, so a change there is a change to it
                patch_path=pipeline.file_path,
                properties={
                    "pipeline": pipeline.properties["pipeline"],
                    "operator": None,
                    "line": max(dataset["line"] - 1, 0),
                    "col": 0,
                    "notes": [],
                },
            )
        )

    def _resource_node(self, record: dict[str, Any], node_id: str, subkind: str) -> Node:
        """A job's node, or a pipeline's."""
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        notes: list[str] = []
        if isinstance(record.get("target"), str):
            notes.append(f"read with the bundle's target {record['target']}")
        elif isinstance(record.get("no_target"), str):
            notes.append(f"read with no target: {record['no_target']}")
        if isinstance(record.get("named_by_folder"), str):
            notes.append(
                f"the bundle is named by its folder, {record.get('folder')}, as "
                f"{record['named_by_folder']}"
            )
        if record.get("paused") is True:
            notes.append("its schedule is paused")
        notes += list(dict.fromkeys(strings(record.get("notes"))))
        properties: dict[str, Any] = {
            "pipeline": pipeline_property(node_id),
            "bundle": record["bundle"],
            "key": record["key"],
            "line": max(record["line"] - 1, 0),
            "col": 0,
            "notes": [clip(n) for n in notes[:NOTES_KEPT]],
        }
        for key in ("target", "no_target", "cron", "timezone", "trigger"):
            if isinstance(record.get(key), str):
                properties[key] = clip(record[key])
        name = record.get("name")
        return self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.PIPELINE,
                name=name if isinstance(name, str) and name else record["key"],
                tool=DATABRICKS,
                subkind=subkind,
                file_path=self._path(record["file"]),
                properties=properties,
            )
        )

    def _task_node(self, job: Node, task: dict[str, Any]) -> Node:
        node_id = task_node_id(job.id, task["key"])
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        kind, code = task.get("type"), task.get("code")
        node = self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.TASK,
                name=task["key"],
                tool=DATABRICKS,
                subkind=kind if isinstance(kind, str) else None,
                file_path=self._path(task["file"]),
                # What it runs, whether or not that can be read: a change there is a change to it
                patch_path=self._path(code) if isinstance(code, str) and code else None,
                properties={
                    "pipeline": job.properties["pipeline"],
                    "operator": None,
                    "line": max(task["line"] - 1, 0),
                    "col": 0,
                    "notes": [],
                },
            )
        )
        self._note(node, strings(task.get("notes")))
        return node

    # Links

    def _sql(self, node: Node, sql: dict[str, Any], context: dict[str, Any]) -> None:
        """What a SQL file or notebook reads and writes, matched to dbt's tables (D-q)."""
        if not isinstance(sql.get("file"), str) or not is_line(sql.get("line")):
            return
        at = {"file": sql["file"], "line": sql["line"], **context}
        for side, writing in (("reads", False), ("writes", True)):
            for table in _tables(sql.get(side)):
                self._table(node, table, writing, at)

    def _table(
        self,
        node: Node,
        table: list[str | None],
        writing: bool,
        at: dict[str, Any],
        guessed: bool = False,
    ) -> None:
        """A table a task reads, or writes, matched to dbt's. ``guessed`` is one whose name rests
        on a guess, such as an environment variable's default."""
        found = self._matched(node, table, writing, at)
        confidence = "heuristic" if found.partial or guessed else "inferred"
        for target in found.nodes:
            kind = written(self.graph, target) if writing else EdgeKind.CONSUMES
            how = _in_its_language(WRITES if writing else READS, at["file"])
            evidence = self._evidence(at, confidence)
            self.graph.add_edge(kind, node.id, target, evidence, transformation=how)

    def _defines(
        self, node: Node, table: list[str | None], at: dict[str, Any], guessed: bool = False
    ) -> None:
        """The table a pipeline's dataset is: it loads the dbt source that reads the table. Where
        dbt builds the table, neither ``loads`` nor ``consumes`` says so: an unknown that names
        what builds it (D-u)."""
        found = self._matched(node, table, True, at)
        sources = [n for n in found.nodes if self.graph.nodes[n].kind is NodeKind.SOURCE]
        evidence = self._evidence(at, "heuristic" if found.partial or guessed else "inferred")
        how = _in_its_language(WRITES, at["file"])
        for source in sources:
            self.graph.add_edge(EdgeKind.LOADS, node.id, source, evidence, transformation=how)
        builders = [n for n in found.nodes if n not in sources]
        if builders:
            name = ".".join(p for p in table if p)
            is_it = "ends the name of" if found.partial else "is"
            self._unknown(
                {
                    **at,
                    "category": "dbt_table",
                    "reason": f"its table, {name}, {is_it} the table dbt builds for "
                    f"{', '.join(builders[:_SEVERAL_SHOWN])}",
                },
                node.id,
                node,
            )

    def _matched(
        self, node: Node, table: list[str | None], writing: bool, at: dict[str, Any]
    ) -> TableMatch:
        """dbt's nodes for a table, with an unknown when its partial name is several's (D-m)."""
        found = self.references.match(table, writing)
        if found.several:
            name = ".".join(p for p in table if p)
            shown = ", ".join(r.removeprefix("relation:") for r in found.several[:_SEVERAL_SHOWN])
            more = len(found.several) - _SEVERAL_SHOWN
            self._unknown(
                {
                    **at,
                    "category": "not_literal",
                    "reason": f"the table name {name!r} is the end of "
                    f"{len(found.several)} relations' names, {shown}"
                    + (f", and {more} more" if more > 0 else ""),
                },
                node.id,
                node,
            )
        return found


def _job_id(record: dict[str, Any]) -> str:
    return pipeline_node_id(DATABRICKS, record["bundle"], "job", record["key"])


def _pipeline_id(record: dict[str, Any]) -> str:
    return pipeline_node_id(DATABRICKS, record["bundle"], "pipeline", record["key"])


def _ran(record: dict[str, Any], task: dict[str, Any]) -> list[tuple[str, str]]:
    """The bundle's job or pipeline a job's task runs, each with how the review says it."""
    found = []
    for kind, make, how in (("job", _job_id, RUNS_JOB), ("pipeline", _pipeline_id, RUNS_PIPELINE)):
        key = task.get(kind)
        if isinstance(key, str) and key:
            found.append((make({**record, "key": key}), how))
    return found


def _tasks(record: dict[str, Any]) -> list[dict[str, Any]]:
    return objects(record.get("tasks"))


def _datasets(record: dict[str, Any]) -> list[dict[str, Any]]:
    """A pipeline's datasets that are named, in names that can be shown."""
    return [d for d in objects(record.get("datasets")) if _well_formed_task(d) and d["key"]]


def _reads(dataset: dict[str, Any]) -> list[dict[str, Any]]:
    """The tables outside its pipeline that a dataset reads, each with where."""
    return [r for r in objects(dataset.get("reads")) if placed(r) and "table" in r]


def _tables(value: Any) -> list[list[str | None]]:
    """A SQL record's tables, each ``[database, schema, table]`` of names that can be shown."""
    if not isinstance(value, list):
        return []
    return [
        table
        for table in value
        if isinstance(table, list)
        and len(table) == 3
        and all(p is None or (isinstance(p, str) and len(p) <= MAX_NAME) for p in table)
        and isinstance(table[2], str)
        and table[2]
    ]


def _in_its_language(how: str, file: str) -> str:
    """What the review says is done to a table, in a file of SQL's or of Python's."""
    return {READS: PYTHON_READS, WRITES: PYTHON_WRITES}[how] if file.endswith(".py") else how


def _well_formed(record: dict[str, Any]) -> bool:
    """A job or pipeline from the child process that names its bundle and key, in names that can be
    shown."""
    return all(
        isinstance(record.get(k), str) and record[k] and len(record[k]) <= MAX_NAME
        for k in ("bundle", "key")
    ) and placed(record)


def _well_formed_task(task: dict[str, Any]) -> bool:
    return isinstance(task.get("key"), str) and len(task["key"]) <= MAX_NAME and placed(task)
