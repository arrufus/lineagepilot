"""Put a DAG scan into the graph: Airflow nodes, their edges and their unknowns (task 5.3).

A scan is held apart from the snapshot of the dbt graph and applied on top of it, because a DAG
file changes far more often than the manifest, and re-indexing costs seconds where a scan costs
milliseconds.

- A task that runs dbt gets an ``orchestrates`` edge to each node it selects. A Cosmos ``DbtDag`` or
  ``DbtTaskGroup`` gets one edge per node at the level of the DAG or group, which is what the file
  states; the per-model task ids Cosmos would render are derived and kept beside it.
- A SQL operator ``consumes`` each dbt node whose table its SQL reads, and loads or runs each it
  writes into (``written``).
- An asset in a task's outlets that names a dbt node's relation is ``written`` too: it loads a
  source, and runs a model, as the task that runs dbt most often declares (D-z). One in its inlets
  ``consumes`` the node. A DAG scheduled on assets runs after each task whose outlets hold one,
  ``task_depends_on``, and either DAG puts the other in the graph (D-y). The rules are the Phase 11
  mapping note's (design §7.1, task 11.3), in ``assets``.
- An annotation adds a declared edge, and answers the scanner's unknown about that task: what it
  ``consumes:`` it consumes, what it ``produces:`` it loads or runs, and what it ``transforms:`` or
  ``validates:`` it runs, as for every reader's tasks. The annotation file's declared consumers
  are not linked here but before, in the server's or the CLI's own process
  (``readers.common.declared.annotate``), so a DAG scan that fails does not lose them (LP-zng);
  this summary counts them and says the file's problems, as it did.
- What a task reads is data flow, so a change to it reaches what the task loads; what the task
  runs is control flow, which carries no change on (LP-5d3, LP-2r6).
- A DAG's node and its tasks' have, besides the DAG file, the workspace modules that it imports or
  reads in, and those that they do in turn (``config_paths``, LP-7po5): a change to a module of
  shared commands or names is a change to them.
- Whatever the scan could not resolve becomes an ``Unresolved`` record, at the call site. A task
  whose command cannot be read and does not mention dbt is counted, not listed: it is usually
  nothing to do with dbt, and one line per such task would bury the rest.

Only DAGs that touch this project are added. Every other DAG file is only counted.

An OpenLineage job of Airflow's integration adds its datasets to the task it names, as ``observed``
edges (D-ai, task 11.6). That reader's part is a guest of this one's (``readers.common.guests``):
it is taken out before this part is, and put back once the new part is in.
"""

from __future__ import annotations

import posixpath
from collections.abc import Iterator, Mapping
from typing import Any

from lineagepilot_core.graph.ids import airflow_dag_id, airflow_task_id
from lineagepilot_core.graph.model import (
    AIRFLOW,
    PIPELINE_KINDS,
    AirflowSummary,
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
from lineagepilot_core.readers.airflow.assets import PROVIDER, Table, identity, table_of
from lineagepilot_core.readers.common.categories import explanation, label
from lineagepilot_core.readers.common.declared import is_declared
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.guests import attach_guests, detach_guests
from lineagepilot_core.readers.common.references import References, link_annotated, written
from lineagepilot_core.readers.common.scan_file import strings
from lineagepilot_core.readers.common.summary import clip, links_to_dbt
from lineagepilot_core.readers.common.unlink import remove_nodes_in_steps
from lineagepilot_core.readers.common.values import weakest
from lineagepilot_core.steps import Steps, finish

AIRFLOW_ORIGINS = frozenset({Origin.DAG_STATIC, Origin.ANNOTATION})
_NOTES_KEPT = 8
# About a millisecond's work a step
_RECORDS_A_STEP = 200
# A longer ID would not fit the protocol, and nobody names a DAG or task like this but on purpose
MAX_NAME = 1000
_WITH_SELECTION = frozenset({"run", "build", "seed", "snapshot"})
# The relations an unknown about a partial name names, at most
_SEVERAL_SHOWN = 3
# The assets a task's outlets, inlets or a DAG's schedule list, at most, as its notes are
_ASSETS_KEPT = 20
# What the protocol 2 view shows: what a task runs, and what it reads, which were both
# orchestrates before LP-2r6
RUNS_OR_READS = (EdgeKind.ORCHESTRATES, EdgeKind.CONSUMES)


def is_airflow(node: Node) -> bool:
    """An Airflow DAG (a pipeline) or task."""
    return node.kind in PIPELINE_KINDS and node.tool == AIRFLOW


def unlink_airflow(graph: MetadataGraph) -> None:
    """Remove everything an earlier scan added, leaving the dbt graph as it was indexed. What
    another reader added to its tasks goes with them, onto that reader's own nodes (D-ai)."""
    finish(detach_guests(graph, AIRFLOW))
    finish(_unlink_in_steps(graph))
    graph.airflow = None
    finish(attach_guests(graph, AIRFLOW))


def _unlink_in_steps(graph: MetadataGraph) -> Steps[None]:
    """What ``unlink_airflow`` takes out, but its summary, a few nodes at a step."""
    yield from remove_nodes_in_steps(graph, [n.id for n in graph.nodes.values() if is_airflow(n)])
    yield
    others = other_readers()
    # What the annotation file declares is ``annotate``'s, and stays until it links again
    declared = frozenset(n.id for n in graph.nodes.values() if is_declared(n))
    graph.unresolved = [u for u in graph.unresolved if not _airflow_unknown(u, others, declared)]


def other_readers() -> tuple[str, ...]:
    """The node IDs of every other reader, as their prefixes: each links what the annotation file
    declares for its tool, its tasks or its consumers (tasks 8.8 and 9.4, LP-pd4)."""
    from lineagepilot_core.readers.registry import READERS  # the registry imports this reader

    return tuple(f"{tool}:" for tool in READERS if tool != AIRFLOW)


def _airflow_unknown(
    unknown: Unresolved, others: tuple[str, ...], declared: frozenset[str]
) -> bool:
    """One of this reader's: from the DAG scan, or from the annotation file about anything but
    another reader's node (``others``), such as a Dagster task the Dagster linker declared, or a
    declared consumer (``declared``)."""
    if unknown.evidence.origin is Origin.ANNOTATION:
        return not unknown.subject.startswith(others) and unknown.subject not in declared
    return unknown.evidence.origin in AIRFLOW_ORIGINS


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has no Airflow nodes, so nobody reads that as "no task is affected".
    The consumers the annotation file declares are linked all the same (LP-zng), and counted."""
    unlink_airflow(graph)
    declared = graph.declared
    graph.airflow = AirflowSummary(
        analysed=False,
        reason=reason,
        annotation_file=declared.file if declared is not None else None,
        problems=declared.problems if declared is not None else (),
        consumers=declared.consumers if declared is not None else 0,
    )


def link_airflow(graph: MetadataGraph, scan: Mapping[str, Any]) -> AirflowSummary:
    """Replace the graph's Airflow part with this scan's. See ``scan_airflow`` for the input."""
    return finish(link_airflow_in_steps(graph, scan))


def link_airflow_in_steps(
    graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
) -> Steps[AirflowSummary]:
    """``link_airflow``, a step at a time (``Reader.link_in_steps``)."""
    graph.airflow = None
    if reading is not None:
        graph.airflow = AirflowSummary(analysed=False, reason=reading)
    # What another reader adds to the tasks is taken out first, and put back on the new ones
    # once they are in, so it never depends on which reader linked last (D-ai). The summary is
    # this reader's alone, so it is counted before, and said once the last step is done.
    yield from detach_guests(graph, AIRFLOW)
    yield from _unlink_in_steps(graph)
    linker = _Linker(graph, scan)
    yield from linker.run()
    yield
    summary = linker.summary()
    yield from attach_guests(graph, AIRFLOW)
    graph.airflow = summary
    return summary


def _named_sensibly(record: dict[str, Any]) -> bool:
    return all(len(record.get(key) or "") <= MAX_NAME for key in ("dag_id", "task_id", "group_id"))


class _Linker:
    def __init__(self, graph: MetadataGraph, scan: Mapping[str, Any]) -> None:
        self.graph = graph
        # Its lists are taken a record at a time, and not kept: from a scan file, they are
        # decoded a batch at a time as they are taken (LP-ey9)
        self.scan = scan
        # Counted with the tasks that cannot be read, as they are taken: such a name cannot be
        # shown either
        self.dropped = 0
        self.project = scan.get("project") or "."
        self.dags: dict[str, dict[str, Any]] = {}
        self.tasks: dict[tuple[str, str], dict[str, Any]] = {}
        self.annotated: set[tuple[str, str]] = set()
        self.opaque = 0
        self.problems: list[str] = list(scan.get("problems") or [])
        # The scan's assets, kept for the order they give (D-y); and its unknowns about them,
        # listed once their DAG is known to be in the graph
        self.assets: list[dict[str, Any]] = []
        self.asset_unknowns: list[dict[str, Any]] = []
        self._by_name: dict[str, str | None] = {}
        self._artifacts: dict[str, ArtifactVersion] = {}
        self.references = References(graph)

    def _named(self, key: str) -> Iterator[dict[str, Any]]:
        """The records of one of the scan's lists, one at a time, but those named too long to be
        shown; those of the links, the SQL and the unknowns are counted as dropped."""
        for record in self.scan.get(key) or ():
            if _named_sensibly(record):
                yield record
            elif key in ("links", "sql", "assets", "unresolved"):
                self.dropped += 1

    def run(self) -> Steps[None]:
        for dag in self._named("dags"):
            if dag["dag_id"] is not None:
                self.dags.setdefault(dag["dag_id"], dag)
        yield
        for task in self._named("tasks"):
            if task["dag_id"] is not None and task["task_id"] is not None:
                self.tasks.setdefault((task["dag_id"], task["task_id"]), task)
        annotations = self.scan.get("annotations") or {}
        # The file's problems as ``annotate`` read them, once for every reader; else the scan's
        declared = self.graph.declared
        self.problems += (
            declared.problems if declared is not None else annotations.get("problems", [])
        )
        for annotation in annotations.get("tasks", []):
            yield
            self._annotation(annotation, annotations.get("file"))
        for link in self._named("links"):
            yield
            if link["status"] == "resolved":
                self._link(link)
        for record in self._named("sql"):
            yield
            if record["status"] == "resolved":
                self._sql(record)
        yield from self._asset_links()
        yield
        self._unknowns(annotations.get("acknowledged", []))
        yield from self._asset_order()
        self._unknown_assets(annotations.get("acknowledged", []))
        yield from self._dependencies()
        self._asset_properties()

    def summary(self) -> AirflowSummary:
        airflow = [n for n in self.graph.nodes.values() if is_airflow(n)]
        files = len(self.scan.get("files", {}))
        folders = tuple(self.scan.get("patterns", ()))
        whole = bool(self.scan.get("whole_workspace"))
        reason = None
        if not files and whole:
            # No folder called dags held one, and the workspace was read for them (LP-nqk)
            reason = (
                f"no DAG files were found in {', '.join(folders)} or anywhere else in the workspace"
            )
        elif not files:
            where = ", ".join(folders) or "the DAG folders"
            reason = (
                f"no DAG files were found in {where}; set lineagePilot.airflow.dagFolders "
                "if they are elsewhere"
            )
        if whole:
            folders = (WORKSPACE,)
        unknowns = sum(1 for u in self.graph.unresolved if u.evidence.origin in AIRFLOW_ORIGINS)
        annotations = self.scan.get("annotations") or {}
        consumers = self.graph.declared.consumers if self.graph.declared is not None else 0
        return AirflowSummary(
            analysed=files > 0 or bool(annotations.get("tasks")) or consumers > 0,
            reason=reason,
            folders=folders,
            dag_files=files,
            dags=sum(n.kind is NodeKind.PIPELINE for n in airflow),
            tasks=sum(n.kind is NodeKind.TASK for n in airflow),
            links=links_to_dbt(self.graph, airflow),
            unknowns=unknowns,
            opaque_tasks=self.opaque + self.dropped,
            annotation_file=annotations.get("file"),
            problems=tuple(self.problems),
            consumers=consumers,
        )

    # Paths and evidence

    def _path(self, file: str) -> str:
        """A path in the workspace, relative to the project, as every other path in the graph."""
        return file if self.project == "." else posixpath.relpath(file, self.project)

    def _modules(self, file: str | None) -> list[str]:
        """The workspace modules that reading a DAG file read: its code runs theirs, so a change
        to one may change what it makes (LP-7po5)."""
        modules = self.scan.get("modules")
        found = modules.get(file) if isinstance(modules, Mapping) and file else None
        return [self._path(m) for m in strings(found) if m]

    def _artifact(self, file: str) -> ArtifactVersion:
        if file not in self._artifacts:
            sha256 = self.scan.get("files", {}).get(file)
            self._artifacts[file] = ArtifactVersion(self._path(file), sha256)
        return self._artifacts[file]

    def _evidence(self, location: dict[str, Any], confidence: str) -> Evidence:
        line = max(location["line"] - 1, 0)
        column = location.get("col") or 0
        return Evidence(
            Origin.DAG_STATIC,
            Confidence(confidence),
            self._artifact(location["file"]),
            Location(self._path(location["file"]), line, column, line, column),
        )

    # Nodes

    def _dag_node(self, dag_id: str, fallback: dict[str, Any] | None = None) -> Node:
        node_id = airflow_dag_id(dag_id)
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        dag = self.dags.get(dag_id) or fallback or {}
        location = dag.get("location") or {}
        file = location.get("file")
        return self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.PIPELINE,
                name=dag_id,
                tool=AIRFLOW,
                subkind="dag",
                owner=dag.get("owner"),
                file_path=self._path(file) if file else None,
                config_paths=self._modules(file),
                properties={
                    "dag": dag_id,
                    "operator": dag.get("how"),
                    "line": max(location.get("line", 1) - 1, 0),
                    "col": location.get("col", 0),
                    "tasks": {},
                    "notes": [],
                },
            )
        )

    def _task_node(
        self, dag_id: str, task_id: str, operator: str | None, record: dict[str, Any]
    ) -> Node:
        self._dag_node(dag_id, record)
        node_id = airflow_task_id(dag_id, task_id)
        existing = self.graph.nodes.get(node_id)
        if existing is not None:
            return existing
        location = record.get("location") or {}
        file = location.get("file")
        known = self.tasks.get((dag_id, task_id)) or {}
        return self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.TASK,
                name=task_id,
                tool=AIRFLOW,
                subkind="task_group" if operator == "DbtTaskGroup" else "task",
                owner=record.get("owner") or known.get("owner"),
                file_path=self._path(file) if file else None,
                config_paths=self._modules(file),
                properties={
                    "dag": dag_id,
                    "operator": operator or known.get("operator"),
                    "line": max(location.get("line", 1) - 1, 0),
                    "col": location.get("col", 0),
                    "tasks": {},
                    "notes": [],
                },
            )
        )

    def _airflow(self, kind: NodeKind) -> list[Node]:
        """The Airflow DAGs, or tasks, in the graph so far."""
        return [n for n in self.graph.nodes.values() if n.kind is kind and is_airflow(n)]

    def _note(self, node: Node, notes: list[str]) -> None:
        kept = node.properties["notes"]
        for note in notes:
            if note not in kept and len(kept) < _NOTES_KEPT:
                kept.append(note)

    # dbt tasks

    def _link(self, link: dict[str, Any]) -> None:
        dag_id = link["dag_id"]
        if link["kind"] == "cosmos_dag":
            node = self._dag_node(dag_id, link)
            node.properties["operator"] = "DbtDag"
            node.owner = node.owner or link.get("owner")
        elif link["kind"] == "cosmos_task_group":
            node = self._task_node(dag_id, link["group_id"], "DbtTaskGroup", link)
        else:
            node = self._task_node(dag_id, link["task_id"], link.get("operator"), link)
        self._note(node, link["notes"])
        command = link.get("dbt_command")
        how = "dbt, through Cosmos" if command == "cosmos_render" else f"dbt {command}"
        evidence = self._evidence(link["location"], link["confidence"])
        derived = {row["unique_id"]: row["task_ids"] for row in link.get("tasks") or []}
        selected = link["resolved_nodes"] or []
        for uid in selected:
            if uid not in self.graph.nodes:
                self._selects_missing(node, link, uid)
                continue
            self.graph.add_edge(EdgeKind.ORCHESTRATES, node.id, uid, evidence, transformation=how)
            if uid in derived:
                node.properties["tasks"][uid] = derived[uid]
        if link.get("extra_tasks"):
            node.properties["extraTasks"] = sorted(x["task_id"] for x in link["extra_tasks"])
        if not selected and (command in _WITH_SELECTION or command == "cosmos_render"):
            self._selects_nothing(node, link)

    def _selects_missing(self, node: Node, link: dict[str, Any], uid: str) -> None:
        self.graph.add_unresolved(
            Unresolved(
                subject=node.id,
                reference=uid,
                reason="the DAG selects this node, but the manifest in the graph does not have it; "
                "it may be stale",
                evidence=self._evidence(link["location"], Confidence.HEURISTIC.value),
            )
        )

    def _selects_nothing(self, node: Node, link: dict[str, Any]) -> None:
        selection = " ".join(link.get("select") or []) or link.get("selector")
        selection = selection or link.get("default_selector") or "everything"
        self.graph.add_unresolved(
            Unresolved(
                subject=node.id,
                reference="selects nothing",
                reason=f"{selection} matches no node in this manifest: was a model renamed?",
                evidence=self._evidence(link["location"], Confidence.HEURISTIC.value),
            )
        )

    # SQL tasks

    def _sql(self, record: dict[str, Any]) -> None:
        node = None
        for tables, how in ((record["reads"], "reads"), (record["writes"], "writes")):
            for table in tables:
                found, partial = self.references.table(table, writing=how == "writes")
                for target in found:
                    node = node or self._task_node(
                        record["dag_id"], record["task_id"], record["operator"], record
                    )
                    confidence = "heuristic" if partial else record["confidence"]
                    evidence = self._evidence(record["location"], confidence)
                    kind = written(self.graph, target) if how == "writes" else EdgeKind.CONSUMES
                    self.graph.add_edge(kind, node.id, target, evidence, transformation=how)
        if node is not None:
            self._note(node, record["notes"])

    # Annotations

    def _annotation(self, annotation: dict[str, Any], file: str | None) -> None:
        dag_id, task_id = annotation["dag_id"], annotation["task"]
        self.annotated.add((dag_id, task_id))
        record = {"owner": annotation.get("owner"), "location": {"file": file, "line": 1, "col": 0}}
        known = self.tasks.get((dag_id, task_id))
        if known is not None:
            record = {**known, "owner": annotation.get("owner") or known.get("owner")}
        node = self._task_node(dag_id, task_id, None, record)
        evidence = Evidence(
            Origin.ANNOTATION, Confidence.DECLARED, self._artifact(file), Location(self._path(file))
        )
        link_annotated(self.graph, self.references, node.id, annotation, file, evidence)

    # Unknowns

    def _unknowns(self, acknowledged: list[dict[str, Any]]) -> None:
        for record in self._named("unresolved"):
            dag_id, task_id = record.get("dag_id"), record.get("task_id")
            if self._answered(record, acknowledged) or (dag_id, task_id) in self.annotated:
                continue
            if record.get("asset"):
                self.asset_unknowns.append(record)
                continue
            if record.get("mentions_dbt") is False:
                self.opaque += 1
                continue
            if record.get("category") == "dependency" and dag_id is None:
                continue
            if record.get("category") == "dependency" and not self._has_dag(dag_id):
                continue
            self._unknown(record)

    def _has_dag(self, dag_id: str) -> bool:
        return airflow_dag_id(dag_id) in self.graph.nodes

    @staticmethod
    def _answered(record: dict[str, Any], acknowledged: list[dict[str, Any]]) -> bool:
        for entry in acknowledged:
            if entry.get("file") and entry["file"] != record["file"]:
                continue
            if entry.get("line") and entry["line"] != record["line"]:
                continue
            if entry.get("dag_id") and entry["dag_id"] != record.get("dag_id"):
                continue
            if entry.get("task_id") and entry["task_id"] != record.get("task_id"):
                continue
            return True
        return False

    def _unknown(self, record: dict[str, Any]) -> None:
        dag_id, task_id = record.get("dag_id"), record.get("task_id")
        location = {"file": record["file"], "line": record["line"], "col": record["col"]}
        if dag_id:
            self._dag_node(dag_id, {"location": location})
            subject = airflow_task_id(dag_id, task_id) if task_id else airflow_dag_id(dag_id)
            if task_id:
                self._task_node(dag_id, task_id, record.get("operator"), {"location": location})
        else:
            # A whole file's unknown is named with the tool, as every reader names its own:
            # a bare path would be grouped under dbt in the review (LP-cwr)
            subject = f"{AIRFLOW}:{self._path(record['file'])}"
        category = record.get("category") or "not_literal"
        where = f"{self._path(record['file'])}:{record['line']}"
        self.graph.add_unresolved(
            Unresolved(
                subject=subject,
                reference=label(category),
                # A reason may quote the file: a selection, a URI, a remote manifest's URL (12.3)
                reason=f"{where}: {clip(record['reason'])}. {explanation(category)}",
                evidence=self._evidence(location, Confidence.HEURISTIC.value),
            )
        )

    # Assets (task 11.3)

    def _asset_links(self) -> Steps[None]:
        """Each outlet and inlet that names a dbt node's relation (D-w to D-z). The scan's assets
        are kept, without their notes, for the order they give."""
        for n, record in enumerate(self._named("assets")):
            if n % _RECORDS_A_STEP == 0:
                yield
            if _asset_record(record):
                self.assets.append(record)
                if record["kind"] == "asset" and record["name"]:
                    self._by_name.setdefault(record["name"], record["uri"])
        yield
        for n, record in enumerate(self.assets):
            if n % _RECORDS_A_STEP == 0:
                yield
            if record["role"] in ("outlet", "inlet"):
                self._asset_link(record)

    def _uri_of(self, record: dict[str, Any]) -> str | None:
        """The URI an asset has: its own, or for a reference by name, that of the asset of that
        name in the scan, or else the name itself, as an asset given only a name has (D-x). An
        alias's assets are known only when it runs."""
        if record["kind"] == "asset":
            return record["uri"]
        if record["kind"] == "ref":
            name = record["name"]
            return self._by_name.get(name, name) if name else record["uri"]
        return None

    def _asset_link(self, record: dict[str, Any]) -> None:
        uri = self._uri_of(record)
        table = table_of(uri)
        if table is None:
            return
        writing = record["role"] == "outlet"
        found = self.references.match(list(table.parts), writing)
        if not (found.nodes or found.several):
            return
        known = self.tasks.get((record["dag_id"], record["task_id"]))
        node = self._task_node(record["dag_id"], record["task_id"], None, known or record)
        if found.several:
            self._several(record, uri or "", table, found.several)
        note = _asset_note(uri or "", table)
        if note and found.nodes:
            self._note(node, [note])
        sure = table.how == PROVIDER and not found.partial
        confidence = weakest(record["confidence"], "inferred" if sure else "heuristic")
        evidence = self._evidence(record["location"], confidence)
        for target in found.nodes:
            kind = written(self.graph, target) if writing else EdgeKind.CONSUMES
            self.graph.add_edge(kind, node.id, target, evidence, transformation=record["role"])

    def _several(self, record: dict[str, Any], uri: str, table: Table, several: list[str]) -> None:
        """An asset whose table is a partial name that several relations end with (D-m)."""
        name = ".".join(table.parts)
        shown = ", ".join(r.removeprefix("relation:") for r in several[:_SEVERAL_SHOWN])
        more = len(several) - _SEVERAL_SHOWN
        location = record["location"]
        self._unknown(
            {
                "file": location["file"],
                "line": location["line"],
                "col": location.get("col") or 0,
                "dag_id": record["dag_id"],
                "task_id": record["task_id"],
                "category": "not_literal",
                "reason": f"the asset {uri!r} names the table {name!r}, the end of {len(several)} "
                f"relations' names, {shown}" + (f", and {more} more" if more > 0 else ""),
            }
        )

    def _asset_order(self) -> Steps[None]:
        """A DAG scheduled on assets runs after each task whose outlets hold one of them (D-y):
        ``task_depends_on`` from that task to the DAG. Two assets are one when Airflow's
        normalised URIs are; a reference matches by the name or URI it gives. Either DAG puts the
        other in the graph, and so on along the assets, so the review can show what runs before
        a DAG that runs dbt and what runs after it."""
        by_uri: dict[str, set[tuple[str, str]]] = {}
        by_name: dict[str, set[tuple[str, str]]] = {}
        for record in self.assets:
            if record["role"] == "outlet" and record["kind"] == "asset" and record["uri"]:
                task = (record["dag_id"], record["task_id"])
                by_uri.setdefault(identity(record["uri"]), set()).add(task)
                by_name.setdefault(record["name"] or record["uri"], set()).add(task)
        pairs: list[tuple[tuple[str, str], dict[str, Any]]] = []
        for record in self.assets:
            if record["role"] != "schedule":
                continue
            if record["kind"] == "ref" and record["name"]:
                producers = by_name.get(record["name"], set())
            elif record["kind"] in ("asset", "ref") and record["uri"]:
                producers = by_uri.get(identity(record["uri"]), set())
            else:
                producers = set()
            pairs += [(p, record) for p in sorted(producers) if p[0] != record["dag_id"]]
        yield
        if not pairs:
            return
        linked: dict[str, set[str]] = {}
        for (dag_id, _), record in pairs:
            linked.setdefault(dag_id, set()).add(record["dag_id"])
            linked.setdefault(record["dag_id"], set()).add(dag_id)
        in_graph = {n.name for n in self._airflow(NodeKind.PIPELINE)}
        waiting = sorted(in_graph & set(linked))
        while waiting:
            for other in sorted(linked.get(waiting.pop(), ())):
                if other not in in_graph:
                    in_graph.add(other)
                    waiting.append(other)
        for n, ((dag_id, task_id), record) in enumerate(pairs):
            if n % _RECORDS_A_STEP == 0:
                yield
            if dag_id not in in_graph:
                continue
            known = self.tasks.get((dag_id, task_id)) or {}
            producer = self._task_node(dag_id, task_id, known.get("operator"), known)
            consumer = self._dag_node(record["dag_id"], self.dags.get(record["dag_id"]))
            evidence = self._evidence(record["location"], record["confidence"])
            self.graph.add_edge(
                EdgeKind.TASK_DEPENDS_ON,
                producer.id,
                consumer.id,
                evidence,
                transformation="asset schedule",
            )

    def _unknown_assets(self, acknowledged: list[dict[str, Any]]) -> None:
        """What could not be read of an asset: listed for a DAG in the graph, else counted, as
        for every task that cannot be read and does not mention dbt (LP-4dz6)."""
        for record in self.asset_unknowns:
            if record.get("dag_id") and self._has_dag(record["dag_id"]):
                self._unknown(record)
            else:
                self.opaque += 1
        self.asset_unknowns = []

    def _asset_properties(self) -> None:
        """Each task's outlets and inlets, and each DAG's assets that it is scheduled on, with the
        dbt nodes each names, on the nodes in the graph: the review and the corpus read them."""
        for record in self.assets:
            role = record["role"]
            subject = (
                airflow_dag_id(record["dag_id"])
                if role == "schedule"
                else airflow_task_id(record["dag_id"], record["task_id"])
            )
            node = self.graph.nodes.get(subject)
            if node is None:
                continue
            uri = self._uri_of(record)
            entry: dict[str, Any] = {"asset": record["name"] or uri, "kind": record["kind"]}
            if uri and uri != entry["asset"]:
                entry["uri"] = uri
            # What it names: an outlet's table is written, so a source's is the source (D-z)
            table = table_of(uri)
            found = self.references.match(list(table.parts), role == "outlet") if table else None
            entry["nodes"] = found.nodes if found is not None else []
            key = "schedule" if role == "schedule" else f"{role}s"  # as design §7.1 names them
            kept = node.properties.setdefault(key, [])
            if entry not in kept and len(kept) < _ASSETS_KEPT:
                kept.append(entry)

    # Task order

    def _dependencies(self) -> Steps[None]:
        """The DAGs in the graph get all their tasks, and the order between them."""
        in_graph = {n.name for n in self._airflow(NodeKind.PIPELINE)}
        for n, ((dag_id, task_id), task) in enumerate(sorted(self.tasks.items())):
            if n % _RECORDS_A_STEP == 0:
                yield
            if dag_id in in_graph:
                self._task_node(dag_id, task_id, task.get("operator"), task)
        for n, edge in enumerate(self.scan.get("dependencies") or ()):
            if n % _RECORDS_A_STEP == 0:
                yield
            upstream, downstream = edge.get("upstream"), edge.get("downstream")
            if edge.get("status") == "unknown" or not upstream or not downstream:
                continue
            if upstream in self.graph.nodes and downstream in self.graph.nodes:
                self.graph.add_edge(
                    EdgeKind.TASK_DEPENDS_ON,
                    upstream,
                    downstream,
                    self._evidence(edge["location"], edge["confidence"]),
                    transformation=edge.get("how"),
                )
        # A task in a group finishes before what follows the group
        yield
        for node in self._airflow(NodeKind.TASK):
            parent = node.id.rsplit(".", 1)[0]
            if parent != airflow_dag_id(node.properties["dag"]) and parent in self.graph.nodes:
                location = self.tasks.get(
                    (node.properties["dag"], node.name), {"location": None}
                ).get("location")
                if location:
                    self.graph.add_edge(
                        EdgeKind.TASK_DEPENDS_ON,
                        node.id,
                        parent,
                        self._evidence(location, Confidence.DECLARED.value),
                        transformation="in group",
                    )


def _asset_record(record: Mapping[str, Any]) -> bool:
    """A scan's asset record the linker can take: its DAG and, but for a schedule, its task."""
    if record.get("role") not in ("outlet", "inlet", "schedule"):
        return False
    if not isinstance(record.get("dag_id"), str):
        return False
    if record["role"] != "schedule" and not isinstance(record.get("task_id"), str):
        return False
    return isinstance(record.get("location"), Mapping) and record.get("kind") in (
        "asset",
        "alias",
        "ref",
    )


def _asset_note(uri: str, table: Table) -> str | None:
    """What a link from an asset that is not in its provider's form says (D-x)."""
    if table.how == "name":
        return f"the asset {uri!r} has no scheme: read as the name of a table"
    if table.how == "form":
        return (
            f"the asset {uri!r} is not in the form Airflow's {table.scheme} provider gives a "
            "URI, which Airflow refuses where that provider is installed: read by its path"
        )
    return None
