"""What a read of the Power BI models adds to a graph, and its summary (task 9.6).

A read is JSON from the reader's child process (``scan_powerbi``), checked here before use. What
the reader adds is composed on top of the indexed graph and taken out again whole: nodes with the
tool ``powerbi``, and unknowns from ``powerbi_project``.

**Tables** are consumers, subkind ``table``, ``powerbi:table.<model>/<table>``, each ``part_of``
its semantic model (D-f), a consumer of subkind ``semantic_model``, ``powerbi:model.<model>``. A
table ``consumes`` the dbt nodes its partitions read, matched as ``References`` matches every
table name:

- a full name is ``inferred``, and so is one through a literal parameter, as ``heuristic``
  (D-l), since a deployment can set another value;
- a partial name is ``heuristic``, and counts only when exactly one relation ends with it;
- a partial name several relations end with is an unknown (D-m), listed when impact reaches any
  of them;
- a name no relation has reads nothing from dbt.

A table also consumes the other tables of its model that its DAX reads.

**Columns and measures** are columns of their table, ``powerbi:table.<model>/<table>#<name>``:

- a data column consumes the dbt column its ``sourceColumn`` names, through the partition's
  steps: as sure as its table's name, as a Looker field is (task 9.4);
- a calculated column or a measure consumes the model's columns and measures its DAX names, and
  a calculated table's column what the table's DAX names, and the tables it names whole;
- a column whose source cannot be followed, after a step the reader does not follow or from a
  native query's column it cannot trace, reads its table's dbt nodes whole, and its unknown is
  listed with it (the owner's decision for Looker, 29 November 2026).

A table that reads nothing from dbt, of its own or through the tables it reads, and has nothing
that cannot be known, is not a node: a table on a file or on data in the query, for example. Nor is
a model with no table that is. The summary counts them (``unlinked``).

**Where impact lists an unknown.** One about a table whose source cannot be known, as a connector
other than the four or a dataflow, or about a whole file or model, is listed in every impact, as
a Looker view's is whose table cannot be known (task 9.3). One about a partial name several
relations end with is listed when impact reaches any of them. One about a column or a measure is
listed when impact reaches it. An entry of ``lineage.yml``'s ``consumers`` with a Power BI ID takes
its node's place (``declared.link_owned``).
"""

from __future__ import annotations

import posixpath
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.graph.ids import bi_name, column_id
from lineagepilot_core.graph.model import (
    POWERBI,
    ArtifactVersion,
    Column,
    ColumnLineageStatus,
    Confidence,
    EdgeKind,
    Evidence,
    LineageState,
    Location,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    ReaderSummary,
    Unresolved,
)
from lineagepilot_core.readers.common.categories import UnknownCategory, explanation, label
from lineagepilot_core.readers.common.declared import link_owned
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.references import References
from lineagepilot_core.readers.powerbi.ids import field_id, model_id, table_id
from lineagepilot_core.readers.powerbi.link_report import PAGE, link_reports

POWERBI_ORIGINS = frozenset({Origin.POWERBI_PROJECT})
FILE_KINDS = ("tmdl", "bim", "reports", "pbix", "over_cap")
NOT_READ = "the Power BI files were not read"
MODEL, TABLE = "semantic_model", "table"
# A declared consumer's subkind, by its ID's kind
_SUBKINDS = {"model": MODEL, "table": TABLE, "page": PAGE}
_TEXT_LIMIT = 4000
_MAX_PROBLEMS = 100
MAX_NAME = 1000
_SEVERAL_SHOWN = 5
_CATEGORIES = {c.value for c in UnknownCategory}
_RESOLVED = ColumnLineageStatus(LineageState.RESOLVED)


def _strings(value: Any) -> list[str]:
    return [v for v in value if isinstance(v, str)] if isinstance(value, list) else []


def _records(value: Any) -> list[dict[str, Any]]:
    return [r for r in value if isinstance(r, dict)] if isinstance(value, list) else []


def _clip(text: str | None) -> str | None:
    if text is None or len(text) <= _TEXT_LIMIT:
        return text
    return text[: _TEXT_LIMIT - 1] + "…"


def unlink_powerbi(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph as it was indexed."""
    for node_id in [n.id for n in graph.nodes.values() if n.tool == POWERBI]:
        graph.remove_node(node_id)
        graph.consumer_lineage.pop(node_id, None)
    graph.unresolved = [u for u in graph.unresolved if not _ours(u)]
    graph.unknown_scope = {u: s for u, s in graph.unknown_scope.items() if not _ours(u)}
    graph.readers.pop(POWERBI, None)


def _ours(unknown: Unresolved) -> bool:
    if unknown.evidence.origin is Origin.ANNOTATION:
        return unknown.subject.startswith(f"{POWERBI}:")
    return unknown.evidence.origin in POWERBI_ORIGINS


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from Power BI, so nobody reads that as "nothing reads it"."""
    unlink_powerbi(graph)
    graph.readers[POWERBI] = ReaderSummary(tool=POWERBI, analysed=False, reason=reason)


def link_powerbi(graph: MetadataGraph, scan: dict[str, Any]) -> ReaderSummary:
    """Replace the graph's Power BI part with this read's. See ``scan_powerbi`` for the input."""
    unlink_powerbi(graph)
    project = scan.get("project")
    project = project if isinstance(project, str) and project else "."
    hashes = scan.get("hashes") if isinstance(scan.get("hashes"), dict) else {}
    annotations = scan.get("annotations") if isinstance(scan.get("annotations"), dict) else {}
    acknowledged = _records(annotations.get("acknowledged"))
    linker = _Linker(graph, project, hashes, acknowledged)
    for model in _records(scan.get("models")):
        if _named(model):
            linker.model(_identified(model))
    link_reports(linker, _records(scan.get("reports")))
    for record in _records(scan.get("unknowns")):
        if _well_formed(record) and not _answered(record, acknowledged):
            linker.whole_file(record)
    file = annotations.get("file") if isinstance(annotations.get("file"), str) else None
    declared = link_owned(
        graph,
        _records(annotations.get("consumers")),
        POWERBI,
        Origin.POWERBI_PROJECT,
        linker.path(file) if file else None,
        linker.references,
        _SUBKINDS,
    )
    files = scan.get("files") if isinstance(scan.get("files"), dict) else {}
    count = sum(len(_strings(files.get(kind))) for kind in FILE_KINDS)
    paths = tuple(_strings(scan.get("paths")))
    analysed, reason = True, None
    if declared:
        pass  # the annotation file declares Power BI consumers: they are linked, whatever was found
    elif not count and paths == (WORKSPACE,):
        reason = "no Power BI semantic models or reports found in the workspace"
    elif not count:
        analysed = False
        where = ", ".join(paths) or "the folders set"
        reason = (
            f"no Power BI semantic models or reports were found in {where}; "
            "set lineagePilot.powerbi.paths if they are elsewhere"
        )
    ours = [n for n in graph.nodes.values() if n.tool == POWERBI]
    summary = ReaderSummary(
        tool=POWERBI,
        analysed=analysed,
        reason=reason,
        paths=paths,
        files=count,
        consumers=sum(n.kind is NodeKind.CONSUMER for n in ours),
        links=sum(len(graph.out_edges(n.id, (EdgeKind.CONSUMES,))) for n in ours),
        unknowns=sum(1 for u in graph.unresolved if _ours(u)),
        problems=tuple(_strings(scan.get("problems"))[:_MAX_PROBLEMS]),
        unlinked=linker.unlinked,
    )
    graph.readers[POWERBI] = summary
    return summary


@dataclass
class _Table:
    """A table, with the dbt nodes its partitions read."""

    record: dict[str, Any]
    dbt: list[tuple[str, Confidence, dict[str, Any]]] = field(default_factory=list)
    several: set[str] = field(default_factory=set)
    # Each partial name several relations end with: its unknown, and the nodes it may be (D-m)
    ambiguous: list[tuple[dict[str, Any], frozenset[str]]] = field(default_factory=list)
    tables: set[str] = field(default_factory=set)  # the model's other tables it reads

    @property
    def name(self) -> str:
        return self.record["name"]

    @property
    def unknown(self) -> bool:
        return any(_well_formed_unknown(u) for u in _records(self.record.get("unknowns")))


class _Linker:
    def __init__(
        self,
        graph: MetadataGraph,
        project: str,
        hashes: dict[str, Any],
        acknowledged: list[dict[str, Any]],
    ) -> None:
        self.graph = graph
        self.project = project
        self.hashes = hashes
        self.acknowledged = acknowledged
        self.adapter = graph.adapter_type
        self.references = References(graph)
        self.unlinked = 0
        self.partial: defaultdict[str, int] = defaultdict(int)
        self.seen: set[Unresolved] = set()

    # Models

    def model(self, model: dict[str, Any]) -> None:
        found: dict[str, _Table] = {}
        for record in _records(model.get("tables")):
            if _named(record) and record["name"] not in found:
                found[record["name"]] = self._matched(_identified(record, model["name"]))
        for table in found.values():
            for column in _records(table.record.get("columns")):
                table.tables.update(r[0] for r in _pairs(column.get("refs")) if r[0] != table.name)
            table.tables.update(t for t in _strings(table.record.get("tables")) if t != table.name)
            table.tables &= set(found)
        nodes = _linked(found)
        self.unlinked += len(found) - len(nodes)
        if not nodes:
            self.unlinked += 1  # a model that reads nothing of this project
            return
        model_node = model["id"]
        self._consumer(
            model_node,
            model["name"],
            MODEL,
            model["file"],
            model["line"],
            {
                "folder": model.get("folder") if isinstance(model.get("folder"), str) else None,
                "format": model.get("format") if isinstance(model.get("format"), str) else None,
                "compatibilityLevel": model.get("compatibility_level")
                if isinstance(model.get("compatibility_level"), int)
                else None,
            },
        )
        for name in sorted(nodes):
            table = found[name]
            record = table.record
            self._consumer(
                record["id"], name, TABLE, record["file"], record["line"], {"model": model["name"]}
            )
            self.graph.add_edge(
                EdgeKind.PART_OF,
                record["id"],
                model_node,
                self.evidence(record["file"], record["line"], Confidence.DECLARED),
            )
            for column in _records(record.get("columns")):
                if _well_formed_column(column) and column["id"] not in self.graph.columns:
                    self.graph.add_column(
                        Column(
                            column["id"],
                            record["id"],
                            column["name"],
                            semantic_type=column.get("kind")
                            if isinstance(column.get("kind"), str)
                            else None,
                            data_type=column.get("type")
                            if isinstance(column.get("type"), str)
                            else None,
                        )
                    )
        ids = {name: found[name].record["id"] for name in nodes}
        for name in sorted(nodes):
            self._edges(found[name], ids)
        for name in sorted(nodes):
            table = found[name]
            node_id = table.record["id"]
            if table.unknown and not table.dbt:
                status = ColumnLineageStatus(LineageState.UNKNOWN, "its source is not known")
            elif self.partial.get(node_id):
                count = self.partial[node_id]
                words = f"{count} reference" + ("" if count == 1 else "s")
                status = ColumnLineageStatus(LineageState.PARTIAL, f"{words} did not resolve")
            else:
                status = _RESOLVED
            self.graph.consumer_lineage[node_id] = status

    def _matched(self, record: dict[str, Any]) -> _Table:
        table = _Table(record)
        for read in _records(record.get("reads")):
            if not (_parts(read.get("parts")) and _located(read)):
                continue
            found = self.references.match(read["parts"])
            confidence = (
                Confidence.HEURISTIC
                if found.partial or read.get("heuristic") is True
                else Confidence.INFERRED
            )
            for node in found.nodes:
                table.dbt.append((node, confidence, read))
            if found.several:
                scope = set(found.several)
                for relation in found.several:
                    scope.update(self.references.builders(relation))
                table.several.update(scope)
                table.ambiguous.append(self._several(read, found.several, scope))
        return table

    def _several(
        self, read: dict[str, Any], several: list[str], scope: set[str]
    ) -> tuple[dict[str, Any], frozenset[str]]:
        name = ".".join(p for p in read["parts"] if p)
        shown = ", ".join(r.removeprefix("relation:") for r in several[:_SEVERAL_SHOWN])
        more = len(several) - _SEVERAL_SHOWN
        unknown = {
            "category": UnknownCategory.NOT_LITERAL.value,
            "reason": f"the table name {name!r} is the end of {len(several)} relations' names, "
            f"{shown}" + (f", and {more} more" if more > 0 else ""),
            "file": read["file"],
            "line": read["line"],
        }
        return unknown, frozenset(scope)

    def _edges(self, table: _Table, ids: dict[str, str]) -> None:
        record = table.record
        node_id = record["id"]
        for node, confidence, read in table.dbt:
            if self.graph.edge(EdgeKind.CONSUMES, node_id, node) is None:
                self.graph.add_edge(
                    EdgeKind.CONSUMES,
                    node_id,
                    node,
                    self.evidence(read["file"], read["line"], confidence),
                )
        for other in sorted(table.tables):
            if other in ids:
                self.graph.add_edge(
                    EdgeKind.CONSUMES,
                    node_id,
                    ids[other],
                    self.evidence(record["file"], record["line"], Confidence.INFERRED),
                )
        for unknown in _records(record.get("unknowns")):
            if _well_formed_unknown(unknown):
                self._unknown(node_id, label(unknown["category"]), unknown, None)
        for unknown, scope in table.ambiguous:
            self._unknown(node_id, label(unknown["category"]), unknown, scope)
        for column in _records(record.get("columns")):
            if _well_formed_column(column):
                self._column(table, column, ids)

    def _column(self, table: _Table, column: dict[str, Any], ids: dict[str, str]) -> None:
        node_id = table.record["id"]
        column_node = column["id"]
        file, line = column["file"], column["line"]
        for read in _records(column.get("reads")):
            if not (_parts(read.get("parts")) and isinstance(read.get("column"), str)):
                continue
            found = self.references.match(read["parts"])
            confidence = (
                Confidence.HEURISTIC
                if found.partial or read.get("heuristic") is True
                else Confidence.INFERRED
            )
            for node in found.nodes:
                target = column_id(node, read["column"], self.adapter)
                if target in self.graph.columns:
                    self.graph.add_edge(
                        EdgeKind.CONSUMES,
                        column_node,
                        target,
                        self.evidence(file, line, confidence),
                    )
                    continue
                self.partial[node_id] += 1
                self._unknown(
                    column_node,
                    f"{self.graph.nodes[node].name}.{read['column']}",
                    {
                        "category": UnknownCategory.NOT_LITERAL.value,
                        "reason": f"{node} has no column {read['column']!r} in the catalog or the "
                        "docs; run dbt docs generate",
                        "file": file,
                        "line": line,
                    },
                    None,
                    scoped=False,
                )
        if column.get("whole") is True:
            for node, confidence, _ in table.dbt:
                if self.graph.edge(EdgeKind.CONSUMES, column_node, node) is None:
                    self.graph.add_edge(
                        EdgeKind.CONSUMES, column_node, node, self.evidence(file, line, confidence)
                    )
        for owner, name in _pairs(column.get("refs")):
            if owner not in ids:
                continue  # a table of other sources: nothing of dbt to read
            target = f"{ids[owner]}#{bi_name(name)}"
            if target in self.graph.columns and target != column_node:
                self.graph.add_edge(
                    EdgeKind.CONSUMES,
                    column_node,
                    target,
                    self.evidence(file, line, Confidence.INFERRED),
                )
        for owner in _strings(column.get("tables")):
            if owner in ids:
                self.graph.add_edge(
                    EdgeKind.CONSUMES,
                    column_node,
                    ids[owner],
                    self.evidence(file, line, Confidence.INFERRED),
                )
        for unknown in _records(column.get("unknowns")):
            if not _well_formed_unknown(unknown):
                continue
            if unknown.get("partial") is True:
                self.partial[node_id] += 1
            reference = unknown.get("reference")
            self._unknown(
                column_node,
                reference if isinstance(reference, str) else label(unknown["category"]),
                unknown,
                None,
                scoped=False,
            )

    # Unknowns

    def _unknown(
        self,
        subject: str,
        reference: str,
        record: dict[str, Any],
        scope: frozenset[str] | None,
        scoped: bool = True,
    ) -> None:
        """An unknown about a table or one of its columns. One about a table whose source cannot
        be known is in every review (``scope`` None); one about a partial name, where impact
        reaches the relations it may be; one about a column, where impact reaches the column."""
        if _answered(record, self.acknowledged):
            return
        unresolved = self._unresolved(subject, reference, record)
        if unresolved in self.seen:
            return
        self.seen.add(unresolved)
        self.graph.add_unresolved(unresolved)
        if scoped:
            self.graph.unknown_scope[unresolved] = scope

    def whole_file(self, record: dict[str, Any]) -> None:
        """An unknown about a file or a model not read, which may hold any table."""
        path = self.path(record["file"])
        unresolved = self._unresolved(f"{POWERBI}:{path}", label(record["category"]), record)
        self.graph.add_unresolved(unresolved)
        self.graph.unknown_scope[unresolved] = None

    def _unresolved(self, subject: str, reference: str, record: dict[str, Any]) -> Unresolved:
        path = self.path(record["file"])
        category = record["category"]
        return Unresolved(
            subject=subject,
            reference=_clip(reference) or reference,
            reason=f"{path}:{record['line']}: {_clip(record['reason'])}. {explanation(category)}",
            evidence=self.evidence(record["file"], record["line"], Confidence.HEURISTIC),
        )

    # Graph

    def path(self, file: str) -> str:
        return file if self.project == "." else posixpath.relpath(file, self.project)

    def evidence(self, file: str, line: int, confidence: Confidence) -> Evidence:
        path = self.path(file)
        at = max(line - 1, 0)
        sha256 = self.hashes.get(file)
        return Evidence(
            Origin.POWERBI_PROJECT,
            confidence,
            ArtifactVersion(path, sha256 if isinstance(sha256, str) else None),
            Location(path, at, 0, at, 0),
        )

    def _consumer(
        self,
        node_id: str,
        name: str,
        subkind: str,
        file: str,
        line: int,
        extra: dict[str, Any],
    ) -> None:
        self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.CONSUMER,
                name=name[:MAX_NAME],
                tool=POWERBI,
                subkind=subkind,
                file_path=self.path(file),
                properties={
                    **{k: v for k, v in extra.items() if v is not None},
                    "line": max(line - 1, 0),
                    "col": 0,
                },
            )
        )


def _linked(found: dict[str, _Table]) -> set[str]:
    """The tables that are nodes: those that read dbt, or may, of their own or through the model's
    other tables."""
    nodes = {name for name, t in found.items() if t.dbt or t.several or t.unknown}
    readers: defaultdict[str, list[str]] = defaultdict(list)
    for name, table in found.items():
        for other in table.tables:
            readers[other].append(name)
    waiting = list(nodes)
    while waiting:
        for reader in readers.get(waiting.pop(), ()):
            if reader not in nodes:
                nodes.add(reader)
                waiting.append(reader)
    return nodes


def _pairs(value: Any) -> list[tuple[str, str]]:
    if not isinstance(value, list):
        return []
    return [
        (p[0], p[1])
        for p in value
        if isinstance(p, list) and len(p) == 2 and all(isinstance(x, str) for x in p)
    ]


def _parts(value: Any) -> bool:
    return (
        isinstance(value, list)
        and len(value) == 3
        and all(p is None or (isinstance(p, str) and len(p) <= MAX_NAME) for p in value)
        and any(isinstance(p, str) and p for p in value)
    )


def _located(record: dict[str, Any]) -> bool:
    return (
        isinstance(record.get("file"), str)
        and 0 < len(record["file"]) <= MAX_NAME
        and isinstance(record.get("line"), int)
        and not isinstance(record.get("line"), bool)
    )


def _named(record: dict[str, Any]) -> bool:
    return (
        isinstance(record.get("name"), str)
        and 0 < len(record["name"]) <= MAX_NAME
        and _located(record)
    )


def _identified(record: dict[str, Any], model: str | None = None) -> dict[str, Any]:
    """A model, or a table of ``model``, with its ID and its columns' IDs, which the child
    process leaves out (``scan._compact``). A column is in its table's file unless it says."""
    if model is None:
        return {**record, "id": model_id(record["name"])}
    table = record["name"]
    columns = []
    for column in _records(record.get("columns")):
        if isinstance(column.get("name"), str) and 0 < len(column["name"]) <= MAX_NAME:
            columns.append(
                {
                    **column,
                    "id": field_id(model, table, column["name"]),
                    "file": column.get("file", record["file"]),
                }
            )
    return {**record, "id": table_id(model, table), "columns": columns}


def _well_formed_column(record: dict[str, Any]) -> bool:
    return _located(record)


def _well_formed_unknown(record: dict[str, Any]) -> bool:
    return (
        record.get("category") in _CATEGORIES
        and isinstance(record.get("reason"), str)
        and _located(record)
    )


def _well_formed(record: dict[str, Any]) -> bool:
    return _well_formed_unknown(record) and record.get("subject") is None


def _answered(record: dict[str, Any], acknowledged: list[dict[str, Any]]) -> bool:
    """Whether the annotation file acknowledges this unknown: by its file, and its line if the
    entry gives one. An entry that names a DAG or a task is about another reader."""
    for entry in acknowledged:
        if not entry.get("file") or entry["file"] != record["file"]:
            continue
        if entry.get("line") and entry["line"] != record["line"]:
            continue
        if entry.get("dag_id") or entry.get("task_id"):
            continue
        return True
    return False


def reader_summary_json(summary: Any) -> dict[str, Any]:
    """The reader's summary as the protocol's ``ReaderSummary`` (protocol 2)."""
    if not isinstance(summary, ReaderSummary):
        summary = ReaderSummary(tool=POWERBI, analysed=False, reason=NOT_READ)
    return {
        "tool": POWERBI,
        "analysed": summary.analysed,
        "reason": _clip(summary.reason),
        "paths": [_clip(p) for p in summary.paths],
        "files": summary.files,
        "pipelines": summary.pipelines,
        "tasks": summary.tasks,
        "consumers": summary.consumers,
        "links": summary.links,
        "unknowns": summary.unknowns,
        "opaqueTasks": summary.opaque_tasks,
        "unlinked": summary.unlinked,
        "problems": [_clip(p) for p in summary.problems],
    }
