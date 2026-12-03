"""What a read of the Lightdash files adds to a graph, and its summary (task 9.5).

A read is JSON from the reader's child process (``scan_lightdash``), checked here before use. What
the reader adds is composed on top of the indexed graph and taken out again whole: nodes with the
tool ``lightdash``, and unknowns from ``lightdash``.

**Tables** (``tables``): by D-i, a dbt model is a Lightdash table when its ``meta`` sets a Lightdash
key, or a downloaded chart is on it. The table is a ``consumer``, subkind ``table``,
``lightdash:table.<model>``, that ``consumes`` its model and each model it joins, and the columns
its joins' ``sql_on`` names. Its metrics and custom dimensions are its columns, each consuming what
its SQL names:

- ``${TABLE}.<column>``, or a bare column, is the model's column: ``declared`` for a metric on a
  column with no SQL of its own, ``inferred`` through SQL;
- ``${dimension}`` and ``${metric}`` name the table's own fields, by their keys, and
  ``${table.field}`` a joined table's, by its alias or its name. A plain dimension is its model's
  column, and a metric or a custom dimension the table's column;
- SQL that cannot be read (a subquery, another table's alias) is an unknown, and the field reads
  its table's models whole, as a Looker field does (the owner's decision, 29 November 2026).

**Charts** are consumers, ``lightdash:chart.<slug>``, that ``consume`` each field they use. A field
ID is ``<table>_<field>``, split at the longest table name the chart's explore has: its base table,
and each join's alias. A chart's custom metrics and dimensions read the fields they are built on.
**Dashboards** are consumers, ``lightdash:dashboard.<slug>``: each chart of their tiles, and each
chart that belongs to them (``dashboardSlug``), is ``part_of`` them (D-f), and they consume the
fields their filters target.

A chart on a model this project does not have reads nothing of it; it is not a node, and the
summary counts it (``unlinked``), as a dashboard of only such charts. An unknown about a chart that
cannot be read, a SQL chart or one on a virtual view, or about a whole file, is in every review,
as a Looker view's is whose table cannot be known (task 9.3). An entry of ``lineage.yml``'s
``consumers`` with a Lightdash ID takes its node's place (``declared.link_owned``).
"""

from __future__ import annotations

import posixpath
import re
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

from lineagepilot_core.graph.ids import column_id
from lineagepilot_core.graph.model import (
    LIGHTDASH,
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
from lineagepilot_core.parsers.sql_lineage import short_error, sqlglot_dialect
from lineagepilot_core.readers.common.categories import UnknownCategory, explanation, label
from lineagepilot_core.readers.common.declared import link_owned
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.references import References
from lineagepilot_core.readers.lightdash.ids import chart_id, dashboard_id, field_id, table_id
from lineagepilot_core.readers.lightdash.tables import Dimension, Metric, Table
from lineagepilot_core.readers.lightdash.tables import tables as project_tables

LIGHTDASH_ORIGINS = frozenset({Origin.LIGHTDASH})
FILE_KINDS = ("charts", "dashboards", "virtual_views", "over_cap")
NOT_READ = "the Lightdash files were not read"
TABLE, CHART, DASHBOARD = "table", "chart", "dashboard"
_SUBKINDS = {TABLE: TABLE, CHART: CHART, DASHBOARD: DASHBOARD}
_TEXT_LIMIT = 4000
_MAX_PROBLEMS = 100
MAX_NAME = 1000
# A field's SQL longer than this is not parsed, as for the semantic layer's expressions
MAX_SQL_CHARS = 10_000
_CATEGORIES = {c.value for c in UnknownCategory}
_REFERENCE = re.compile(r"\$\{((?!(?:lightdash|ld)\.)[a-zA-Z0-9_.-]+)\}")
_TABLE_COLUMN = re.compile(r"\s*\$\{TABLE\}\.(\w+)\s*")
_TABLE_ALIAS = "lp_table"
_REF_MARK = re.compile(r"lp_ref_(\d+)", re.IGNORECASE)
_RESOLVED = ColumnLineageStatus(LineageState.RESOLVED)
_STRENGTH = (Confidence.DECLARED, Confidence.INFERRED, Confidence.HEURISTIC)


def _strings(value: Any) -> list[str]:
    return [v for v in value if isinstance(v, str)] if isinstance(value, list) else []


def _records(value: Any) -> list[dict[str, Any]]:
    return [r for r in value if isinstance(r, dict)] if isinstance(value, list) else []


def _clip(text: str | None) -> str | None:
    if text is None or len(text) <= _TEXT_LIMIT:
        return text
    return text[: _TEXT_LIMIT - 1] + "…"


def _weakest(*levels: Confidence) -> Confidence:
    return max(levels, key=_STRENGTH.index)


def unlink_lightdash(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph as it was indexed."""
    for node_id in [n.id for n in graph.nodes.values() if n.tool == LIGHTDASH]:
        graph.remove_node(node_id)
        graph.consumer_lineage.pop(node_id, None)
    graph.unresolved = [u for u in graph.unresolved if not _ours(u)]
    graph.unknown_scope = {u: s for u, s in graph.unknown_scope.items() if not _ours(u)}
    graph.readers.pop(LIGHTDASH, None)


def _ours(unknown: Unresolved) -> bool:
    if unknown.evidence.origin is Origin.ANNOTATION:
        return unknown.subject.startswith(f"{LIGHTDASH}:")
    return unknown.evidence.origin in LIGHTDASH_ORIGINS


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from Lightdash, so nobody reads that as "nothing reads it"."""
    unlink_lightdash(graph)
    graph.readers[LIGHTDASH] = ReaderSummary(tool=LIGHTDASH, analysed=False, reason=reason)


def link_lightdash(graph: MetadataGraph, scan: dict[str, Any]) -> ReaderSummary:
    """Replace the graph's Lightdash part with this read's. See ``scan_lightdash`` for the input."""
    unlink_lightdash(graph)
    project = scan.get("project")
    project = project if isinstance(project, str) and project else "."
    hashes = scan.get("hashes") if isinstance(scan.get("hashes"), dict) else {}
    annotations = scan.get("annotations") if isinstance(scan.get("annotations"), dict) else {}
    acknowledged = _records(annotations.get("acknowledged"))
    linker = _Linker(graph, project, hashes, acknowledged)
    charts = [c for c in _records(scan.get("charts")) if _named(c, "slug")]
    linker.tables(charts)
    linker.charts(charts)
    linker.dashboards([d for d in _records(scan.get("dashboards")) if _named(d, "slug")])
    for record in _records(scan.get("unknowns")):
        if _well_formed(record) and not _answered(record, acknowledged):
            linker.unknown(record)
    file = annotations.get("file") if isinstance(annotations.get("file"), str) else None
    declared = link_owned(
        graph,
        _records(annotations.get("consumers")),
        LIGHTDASH,
        Origin.LIGHTDASH,
        linker.path(file) if file else None,
        linker.references,
        _SUBKINDS,
    )
    files = scan.get("files") if isinstance(scan.get("files"), dict) else {}
    count = sum(len(_strings(files.get(kind))) for kind in FILE_KINDS)
    paths = tuple(_strings(scan.get("paths")))
    analysed, reason = True, None
    if declared or linker.meta_tables:
        pass  # the manifest's meta or the annotation file shows Lightdash: what it reads is linked
    elif not count and paths == (WORKSPACE,):
        reason = "no Lightdash charts or dashboards found in the workspace"
    elif not count:
        analysed = False
        where = ", ".join(paths) or "the folders set"
        reason = (
            f"no Lightdash charts or dashboards were found in {where}; "
            "set lineagePilot.lightdash.paths if they are elsewhere"
        )
    ours = [n for n in graph.nodes.values() if n.tool == LIGHTDASH]
    summary = ReaderSummary(
        tool=LIGHTDASH,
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
    graph.readers[LIGHTDASH] = summary
    return summary


@dataclass(frozen=True, slots=True)
class _Target:
    """What a reference reads: a column of the graph, or a whole node when it cannot be known."""

    ref: str
    node: str
    confidence: Confidence


class _Unreadable(Exception):
    def __init__(self, category: UnknownCategory, reason: str) -> None:
        super().__init__(reason)
        self.category = category
        self.reason = reason


class _Linker:
    def __init__(
        self,
        graph: MetadataGraph,
        project: str,
        hashes: dict[str, Any],
        acknowledged: list[dict[str, Any]] | None = None,
    ) -> None:
        self.graph = graph
        self.project = project
        self.hashes = hashes
        # The annotation file's answers: they answer what linking finds too, as for Looker and
        # Power BI, not only what the read found (LP-zul)
        self.acknowledged = acknowledged or []
        self.adapter = graph.adapter_type
        self.dialect = sqlglot_dialect(graph.adapter_type)
        self.references = References(graph)
        self.all: dict[str, Table] = project_tables(graph)
        self.nodes: dict[str, Table] = {}  # the tables that are nodes, by name
        self.explores: dict[str, tuple[Table, dict[str, Table]]] = {}
        self.unresolved: defaultdict[str, int] = defaultdict(int)
        self.unknown_charts: set[str] = set()
        self.unlinked = 0
        self.meta_tables = 0
        for table in self.all.values():
            self.explores.setdefault(table.name, (table, self._tables_of(table, table.joins)))
            for name, joins in table.explores.items():
                self.explores.setdefault(name, (table, self._tables_of(table, joins)))

    def _tables_of(self, base: Table, joins: list[Any]) -> dict[str, Table]:
        """An explore's tables, by the name its field IDs give each: the base table's own, and
        each join's alias."""
        found = {base.name: base}
        for join in joins:
            table = self.all.get(join.model)
            if table is not None:
                found.setdefault(join.alias, table)
        return found

    # Tables

    def tables(self, charts: list[dict[str, Any]]) -> None:
        # By D-i, a chart on a model makes it a table: its main query's explore, or a merged one's
        named = [c.get("explore") for c in charts if c.get("unknown") is not True]
        named += [m.get("explore") for c in charts for m in _records(c.get("merged"))]
        used = {
            self.explores[e][0].name for e in named if isinstance(e, str) and e in self.explores
        }
        for name in sorted(self.all):
            table = self.all[name]
            if table.lightdash or name in used:
                self.nodes[name] = table
                self.meta_tables += int(table.lightdash)
        for table in self.nodes.values():
            self._table_node(table)
        for table in self.nodes.values():
            self._table_reads(table)
        for table in self.nodes.values():
            self.graph.consumer_lineage[table_id(table.name)] = self._status(table_id(table.name))

    def _table_node(self, table: Table) -> None:
        node = table.node
        node_id = table_id(table.name)
        self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.CONSUMER,
                name=table.name,
                tool=LIGHTDASH,
                subkind=TABLE,
                file_path=node.patch_path or node.file_path,
                properties={"model": node.id},
            )
        )
        for dimension in table.dimensions.values():
            if dimension.custom:
                self._column(table, dimension.name, "dimension", dimension.type)
        for metric in table.metrics.values():
            self._column(table, metric.name, "metric", metric.type)

    def _column(self, table: Table, name: str, role: str, kind: str | None) -> None:
        column = field_id(table.name, name)
        if column not in self.graph.columns:
            self.graph.add_column(
                Column(column, table_id(table.name), name, semantic_type=role, data_type=kind)
            )

    def _table_reads(self, table: Table) -> None:
        node_id = table_id(table.name)
        evidence = self._manifest_evidence(table, Confidence.DECLARED)
        self.graph.add_edge(EdgeKind.CONSUMES, node_id, table.node.id, evidence)
        tables = self._tables_of(table, table.joins)
        for join in table.joins:
            joined = self.all.get(join.model)
            if joined is None:
                self._unknown(
                    node_id,
                    join.model,
                    f"meta.joins names the model {join.model!r}, which this project does not have",
                    table,
                )
                continue
            self.graph.add_edge(
                EdgeKind.CONSUMES,
                node_id,
                joined.node.id,
                self._manifest_evidence(table, Confidence.DECLARED),
            )
            if join.sql_on:
                self._reads(
                    node_id, node_id, join.sql_on, joined, tables, table, Confidence.INFERRED
                )
        for key, meta_key, problem in table.problems:
            self._unknown(node_id, f"{meta_key}.{key}", problem, table)
        for dimension in table.dimensions.values():
            if dimension.custom:
                column = field_id(table.name, dimension.name)
                self._reads(
                    node_id, column, dimension.sql, table, tables, table, Confidence.INFERRED
                )
        for metric in table.metrics.values():
            column = field_id(table.name, metric.name)
            if metric.sql is None:
                self._unknown(
                    column, metric.name, "the metric has no sql, which Lightdash requires", table
                )
                continue
            dimension = table.dimensions.get(metric.column) if metric.column else None
            sure = (
                Confidence.DECLARED
                if dimension is not None and not dimension.custom and metric.sql == dimension.sql
                else Confidence.INFERRED
            )
            self._reads(node_id, column, metric.sql, table, tables, table, sure)
            for name in metric.filters:
                self._reference(node_id, column, name, table, tables, table)

    def _reads(
        self,
        node_id: str,
        reader: str,
        sql: str,
        current: Table,
        tables: dict[str, Table],
        owner: Table,
        sure: Confidence,
    ) -> None:
        """``reader``, a table's column or the table itself, reads what ``sql`` names."""
        try:
            targets = self._sql(sql, current, tables)
        except _Unreadable as error:
            self._unknown(reader, _quoted(sql), error.reason, owner, error.category)
            if reader != node_id:  # a column: it reads its tables whole
                for table in tables.values():
                    self._edge(
                        node_id,
                        reader,
                        _Target(table.node.id, table.node.id, Confidence.INFERRED),
                        owner,
                    )
            return
        for target in targets:
            self._edge(
                node_id,
                reader,
                _Target(target.ref, target.node, _weakest(target.confidence, sure)),
                owner,
            )

    def _reference(
        self,
        node_id: str,
        reader: str,
        name: str,
        current: Table,
        tables: dict[str, Table],
        owner: Table,
    ) -> None:
        try:
            target = self._named(name, current, tables)
        except _Unreadable as error:
            self._unknown(reader, name, error.reason, owner, error.category)
            return
        if target is not None:
            self._edge(node_id, reader, target, owner)

    def _sql(self, sql: str, current: Table, tables: dict[str, Table]) -> list[_Target]:
        """What Lightdash SQL names, in ``current``'s context in an explore of ``tables``."""
        if found := _TABLE_COLUMN.fullmatch(sql):
            # The column, named outright: as sure as the caller says its SQL is
            return [self._model_column(current, found.group(1), Confidence.DECLARED)]
        if len(sql) > MAX_SQL_CHARS:
            raise _Unreadable(
                UnknownCategory.LIMIT,
                f"the SQL is over {MAX_SQL_CHARS:,} characters, and was not read",
            )
        references: list[str] = []

        def placeholder(found: re.Match[str]) -> str:
            references.append(found.group(1))
            return f"lp_ref_{len(references) - 1}"

        text = sql.replace("${TABLE}", _TABLE_ALIAS)
        text = _REFERENCE.sub(placeholder, text)
        out: list[_Target] = []
        if not text.replace(_TABLE_ALIAS, "").strip() and not references:
            return out
        from sqlglot import exp, parse_one

        try:
            tree = parse_one(text, read=self.dialect)
        except Exception as error:  # sqlglot raises several types; hostile SQL recurses deeply
            raise _Unreadable(
                UnknownCategory.SQL, f"the SQL cannot be parsed: {short_error(error)}"
            ) from None
        if tree is None or tree.find(exp.Query, exp.Subquery) is not None:
            raise _Unreadable(
                UnknownCategory.SQL, "the SQL has a subquery, so what it reads is not known"
            )
        for column in tree.find_all(exp.Column):
            marked = _REF_MARK.fullmatch(column.name) if not column.table else None
            if marked is not None:
                target = self._named(references[int(marked.group(1))], current, tables)
                if target is not None:
                    out.append(target)
            elif not column.table or column.table.lower() in (_TABLE_ALIAS, current.name.lower()):
                if column.name:
                    out.append(self._model_column(current, column.name, Confidence.INFERRED))
            else:
                raise _Unreadable(
                    UnknownCategory.NOT_LITERAL,
                    f"{column.sql(dialect=self.dialect)} names the table alias {column.table!r}, "
                    "which the reader cannot follow",
                )
        return out

    def _named(self, name: str, current: Table, tables: dict[str, Table]) -> _Target | None:
        """``${field}`` in ``current``, or ``${table.field}`` in another table of the explore."""
        table, field = current, name
        if "." in name:
            prefix, _, field = name.partition(".")
            table = tables.get(prefix) or next(
                (t for t in tables.values() if t.name == prefix), None
            )
            if table is None:
                raise _Unreadable(
                    UnknownCategory.NOT_LITERAL,
                    f"${{{name}}} names a table the explore does not have",
                )
        dimension = table.dimensions.get(field) or next(
            (d for k, d in table.dimensions.items() if k.lower() == field.lower()), None
        )
        if dimension is not None:
            return self._dimension(table, dimension)
        if field in table.metrics:
            return self._metric(table, table.metrics[field])
        raise _Unreadable(
            UnknownCategory.NOT_LITERAL, f"${{{name}}} names no dimension or metric of {table.name}"
        )

    def _dimension(self, table: Table, dimension: Dimension) -> _Target | None:
        if not dimension.custom:
            return self._model_column(table, dimension.column or dimension.key, Confidence.DECLARED)
        if table.name not in self.nodes:  # pragma: no cover - a custom field makes a table a node
            return None
        return _Target(
            field_id(table.name, dimension.name), table_id(table.name), Confidence.DECLARED
        )

    def _metric(self, table: Table, metric: Metric) -> _Target | None:
        if table.name not in self.nodes:  # pragma: no cover - a metric makes a table a node
            return None
        return _Target(field_id(table.name, metric.name), table_id(table.name), Confidence.DECLARED)

    def _model_column(self, table: Table, name: str, sure: Confidence) -> _Target:
        target = column_id(table.node.id, name, self.adapter)
        if target not in self.graph.columns:
            raise _Unreadable(
                UnknownCategory.NOT_LITERAL,
                f"{table.node.id} has no column {name!r} in the catalog or the docs; run dbt docs "
                "generate",
            )
        return _Target(target, table.node.id, sure)

    # Charts

    def charts(self, records: list[dict[str, Any]]) -> None:
        for record in records:
            slug = record["slug"]
            node_id = chart_id(slug)
            if node_id in self.graph.nodes:  # pragma: no cover - the child process reads one
                continue
            if record.get("unknown") is True:
                self._consumer(node_id, record.get("name") or slug, CHART, record)
                self.unknown_charts.add(node_id)
                self.graph.consumer_lineage[node_id] = ColumnLineageStatus(
                    LineageState.UNKNOWN, "what its SQL reads is not read"
                )
                continue
            explore = record.get("explore")
            if not isinstance(explore, str) or explore not in self.explores:
                self.unlinked += 1  # on a model this project does not have
                continue
            self._consumer(node_id, record.get("name") or slug, CHART, record)
            self._chart_reads(node_id, record, explore)
            self.graph.consumer_lineage[node_id] = self._status(node_id)

    def _chart_reads(self, node_id: str, record: dict[str, Any], explore: str) -> None:
        base, tables = self.explores[explore]
        custom = self._custom(node_id, record, base, tables)
        skip = set(_strings(record.get("calculations")))
        for read in _records(record.get("fields")):
            self._field_id(node_id, read, base, tables, custom, skip, record)
        for read in _records(record.get("references")):
            name = read.get("name")
            if isinstance(name, str) and _located_line(read):
                self._chart_reference(node_id, name, read, base, tables, record)
        for merged in _records(record.get("merged")):
            other = merged.get("explore")
            if not isinstance(other, str) or other not in self.explores:
                continue  # a query on another project's model
            other_base, other_tables = self.explores[other]
            for read in _records(merged.get("fields")):
                self._field_id(node_id, read, other_base, other_tables, {}, skip, record)

    def _custom(
        self, node_id: str, record: dict[str, Any], base: Table, tables: dict[str, Table]
    ) -> dict[str, list[_Target]]:
        """A chart's custom metrics and dimensions, by field ID, with what each reads."""
        found: dict[str, list[_Target]] = {}
        for metric in _records(record.get("custom_metrics")):
            name, table_name = metric.get("name"), metric.get("table")
            if not isinstance(name, str) or not isinstance(table_name, str):
                continue
            table = tables.get(table_name) or self.all.get(table_name) or base
            reads: list[_Target] = []
            sql = metric.get("sql")
            try:
                if isinstance(sql, str):
                    reads += self._sql(sql, table, tables)
                if isinstance(metric.get("base"), str):
                    target = self._named(metric["base"], table, tables)
                    reads += [target] if target is not None else []
            except _Unreadable as error:
                self._chart_unknown(node_id, f"{table_name}_{name}", error, record, metric)
                reads += [
                    _Target(t.node.id, t.node.id, Confidence.INFERRED) for t in tables.values()
                ]
            found[f"{table_name}_{name}"] = reads
        for dimension in _records(record.get("custom_dimensions")):
            identity = dimension.get("id")
            if not isinstance(identity, str):
                continue
            table = tables.get(dimension.get("table") or "") or base
            reads = []
            try:
                if isinstance(dimension.get("dimension"), str):
                    target = self._split(dimension["dimension"], tables)
                    reads += [target] if target is not None else []
                if isinstance(dimension.get("sql"), str):
                    reads += self._sql(dimension["sql"], table, tables)
            except _Unreadable as error:
                self._chart_unknown(node_id, identity, error, record, dimension)
                reads += [
                    _Target(t.node.id, t.node.id, Confidence.INFERRED) for t in tables.values()
                ]
            found[identity] = reads
        return found

    def _field_id(
        self,
        node_id: str,
        read: dict[str, Any],
        base: Table,
        tables: dict[str, Table],
        custom: dict[str, list[_Target]],
        skip: set[str],
        record: dict[str, Any],
    ) -> None:
        identity = read.get("id")
        if not isinstance(identity, str) or not _located_line(read) or identity in skip:
            return
        if identity in custom:
            for target in custom[identity]:
                self._chart_edge(node_id, target, record, read)
            return
        try:
            target = self._split(identity, tables)
        except _Unreadable as error:  # pragma: no cover - a plain dimension is a graph column
            self._chart_unknown(node_id, identity, error, record, read, partial=True)
            return
        if target is None:
            self._chart_unknown(
                node_id,
                identity,
                _Unreadable(
                    UnknownCategory.NOT_LITERAL,
                    f"the explore {base.name} has no field {identity!r}",
                ),
                record,
                read,
                partial=True,
            )
            return
        self._chart_edge(node_id, target, record, read)

    def _chart_reference(
        self,
        node_id: str,
        name: str,
        read: dict[str, Any],
        base: Table,
        tables: dict[str, Table],
        record: dict[str, Any],
    ) -> None:
        try:
            target = self._named(name, base, tables)
        except _Unreadable as error:
            self._chart_unknown(node_id, name, error, record, read, partial=True)
            return
        if target is not None:
            self._chart_edge(node_id, target, record, read)

    def _split(self, identity: str, tables: dict[str, Table]) -> _Target | None:
        """A field ID, ``<table>_<field>``, split at the longest table name that has the field."""
        for name in sorted(tables, key=len, reverse=True):
            if not identity.startswith(f"{name}_"):
                continue
            table = tables[name]
            field = identity[len(name) + 1 :].replace("__", ".")
            dimension = table.dimension(field)
            if dimension is not None:
                return self._dimension(table, dimension)
            if field in table.metrics:
                return self._metric(table, table.metrics[field])
        return None

    # Dashboards

    def dashboards(self, records: list[dict[str, Any]]) -> None:
        belongs: defaultdict[str, list[str]] = defaultdict(list)
        for node in self.graph.nodes.values():
            if node.tool == LIGHTDASH and node.subkind == CHART:
                slug = node.properties.get("dashboard")
                if isinstance(slug, str):
                    belongs[slug].append(node.id)
        for record in records:
            slug = record["slug"]
            node_id = dashboard_id(slug)
            if node_id in self.graph.nodes:  # pragma: no cover - the child process reads one
                continue
            charts = [
                (chart_id(c["slug"]), c)
                for c in _records(record.get("charts"))
                if isinstance(c.get("slug"), str) and chart_id(c["slug"]) in self.graph.nodes
            ]
            filters = [
                f
                for f in _records(record.get("filters"))
                if isinstance(f.get("field"), str) and isinstance(f.get("table"), str)
            ]
            ours = [f for f in filters if self._filter_table(f["table"]) is not None]
            if not charts and not belongs.get(slug) and not ours:
                self.unlinked += 1
                continue
            self._consumer(node_id, record.get("name") or slug, DASHBOARD, record)
            for chart, place in charts:
                self.graph.add_edge(
                    EdgeKind.PART_OF,
                    chart,
                    node_id,
                    self._file_evidence(record, place, Confidence.DECLARED),
                )
            for chart in belongs.get(slug, ()):
                if self.graph.edge(EdgeKind.PART_OF, chart, node_id) is None:
                    self.graph.add_edge(
                        EdgeKind.PART_OF,
                        chart,
                        node_id,
                        self._file_evidence(record, record, Confidence.DECLARED),
                    )
            for rule in ours:
                table = self._filter_table(rule["table"])
                assert table is not None
                tables = {rule["table"]: table}
                try:
                    target = self._split(rule["field"], tables)
                except _Unreadable as error:  # pragma: no cover - as for a chart's fields
                    self._chart_unknown(node_id, rule["field"], error, record, rule, partial=True)
                    continue
                if target is None:
                    self._chart_unknown(
                        node_id,
                        rule["field"],
                        _Unreadable(
                            UnknownCategory.NOT_LITERAL,
                            f"the table {rule['table']} has no field {rule['field']!r}",
                        ),
                        record,
                        rule,
                        partial=True,
                    )
                    continue
                self._chart_edge(node_id, target, record, rule)
            self.graph.consumer_lineage[node_id] = self._status(node_id)

    def _filter_table(self, name: str) -> Table | None:
        """The table a dashboard filter's ``tableName`` is: a table's name, or a join's alias."""
        if name in self.all:
            return self.all[name]
        for _, tables in self.explores.values():
            if name in tables:
                return tables[name]
        return None

    # Unknowns

    def unknown(self, record: dict[str, Any]) -> None:
        unresolved = self._file_unresolved(record)
        self.graph.add_unresolved(unresolved)
        subject = record["subject"]
        if subject is None or subject in self.unknown_charts:
            # A file not read, or a chart whose SQL is not read, may read anything
            self.graph.unknown_scope[unresolved] = None

    def _unknown(
        self,
        subject: str,
        reference: str,
        reason: str,
        table: Table,
        category: UnknownCategory = UnknownCategory.NOT_LITERAL,
    ) -> None:
        """An unknown about a table or its field, read from the manifest: at its YAML file."""
        owner = table_id(table.name)
        if subject.startswith(f"{owner}#") or subject == owner:
            self.unresolved[owner] += 1
        path = table.node.patch_path or table.node.file_path
        # Answered by the YAML file that documents the model, a path in the dbt project, which
        # the annotation file names from the workspace
        if path and self._answered(
            path if self.project == "." else posixpath.join(self.project, path), None
        ):
            return
        self.graph.add_unresolved(
            Unresolved(
                subject,
                reference,
                f"{path}: {reason}. {explanation(category)}"
                if path
                else f"{reason}. {explanation(category)}",
                self._manifest_evidence(table, Confidence.HEURISTIC),
            )
        )

    def _chart_unknown(
        self,
        node_id: str,
        reference: str,
        error: _Unreadable,
        record: dict[str, Any],
        place: dict[str, Any],
        partial: bool = False,
    ) -> None:
        if partial:  # a field it reads that is not found: what it reads is partly known
            self.unresolved[node_id] += 1
        line = place.get("line") if isinstance(place.get("line"), int) else record.get("line", 1)
        if self._answered(record["file"], line):
            return
        evidence = self._file_evidence(record, place, Confidence.HEURISTIC)
        path = evidence.location.path if evidence.location else record["file"]
        self.graph.add_unresolved(
            Unresolved(
                node_id,
                reference,
                f"{path}:{line}: {_clip(error.reason)}. {explanation(error.category)}",
                evidence,
            )
        )

    def _answered(self, file: str, line: int | None) -> bool:
        return _answered({"file": file, "line": line}, self.acknowledged)

    # Graph

    def path(self, file: str) -> str:
        return file if self.project == "." else posixpath.relpath(file, self.project)

    def _consumer(self, node_id: str, name: Any, subkind: str, record: dict[str, Any]) -> None:
        properties: dict[str, Any] = {"line": max(_line(record) - 1, 0), "col": 0}
        if subkind == CHART and isinstance(record.get("dashboard"), str):
            properties["dashboard"] = record["dashboard"]
        self.graph.add_node(
            Node(
                id=node_id,
                kind=NodeKind.CONSUMER,
                name=str(name)[:MAX_NAME],
                tool=LIGHTDASH,
                subkind=subkind,
                file_path=self.path(record["file"]),
                properties=properties,
            )
        )

    def _edge(self, node_id: str, reader: str, target: _Target, table: Table) -> None:
        evidence = self._manifest_evidence(table, target.confidence)
        if reader != target.ref:
            self.graph.add_edge(EdgeKind.CONSUMES, reader, target.ref, evidence)
        if (
            target.node != node_id
            and self.graph.edge(EdgeKind.CONSUMES, node_id, target.node) is None
        ):
            self.graph.add_edge(EdgeKind.CONSUMES, node_id, target.node, evidence)

    def _chart_edge(
        self, node_id: str, target: _Target, record: dict[str, Any], place: dict[str, Any]
    ) -> None:
        evidence = self._file_evidence(record, place, target.confidence)
        self.graph.add_edge(EdgeKind.CONSUMES, node_id, target.ref, evidence)
        if (
            target.node != target.ref
            and self.graph.edge(EdgeKind.CONSUMES, node_id, target.node) is None
        ):
            self.graph.add_edge(EdgeKind.CONSUMES, node_id, target.node, evidence)

    def _manifest_evidence(self, table: Table, confidence: Confidence) -> Evidence:
        path = table.node.patch_path or table.node.file_path
        return Evidence(
            Origin.LIGHTDASH, confidence, self.graph.manifest, Location(path) if path else None
        )

    def _file_evidence(
        self, record: dict[str, Any], place: dict[str, Any], confidence: Confidence
    ) -> Evidence:
        path = self.path(record["file"])
        line = max(_line(place) - 1, 0)
        sha256 = self.hashes.get(record["file"])
        return Evidence(
            Origin.LIGHTDASH,
            confidence,
            ArtifactVersion(path, sha256 if isinstance(sha256, str) else None),
            Location(path, line, 0, line, 0),
        )

    def _file_unresolved(self, record: dict[str, Any]) -> Unresolved:
        path = self.path(record["file"])
        line = max(record["line"] - 1, 0)
        category = record["category"]
        sha256 = self.hashes.get(record["file"])
        return Unresolved(
            subject=record["subject"] or f"{LIGHTDASH}:{path}",
            reference=label(category),
            reason=f"{path}:{record['line']}: {_clip(record['reason'])}. {explanation(category)}",
            evidence=Evidence(
                Origin.LIGHTDASH,
                Confidence.HEURISTIC,
                ArtifactVersion(path, sha256 if isinstance(sha256, str) else None),
                Location(path, line, 0, line, 0),
            ),
        )

    def _status(self, node_id: str) -> ColumnLineageStatus:
        count = self.unresolved.get(node_id, 0)
        if count:
            words = f"{count} reference" + ("" if count == 1 else "s")
            return ColumnLineageStatus(LineageState.PARTIAL, f"{words} did not resolve")
        return _RESOLVED


def _quoted(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= 200 else text[:199] + "…"


def _line(record: dict[str, Any]) -> int:
    line = record.get("line")
    return line if isinstance(line, int) and not isinstance(line, bool) and line > 0 else 1


def _located_line(record: dict[str, Any]) -> bool:
    return isinstance(record.get("line"), int) and not isinstance(record.get("line"), bool)


def _named(record: dict[str, Any], key: str) -> bool:
    value = record.get(key)
    return (
        isinstance(value, str)
        and 0 < len(value) <= MAX_NAME
        and isinstance(record.get("file"), str)
        and 0 < len(record["file"]) <= MAX_NAME
    )


def _well_formed(record: dict[str, Any]) -> bool:
    subject = record.get("subject")
    return (
        record.get("category") in _CATEGORIES
        and isinstance(record.get("reason"), str)
        and isinstance(record.get("file"), str)
        and 0 < len(record["file"]) <= MAX_NAME
        and isinstance(record.get("line"), int)
        and not isinstance(record.get("line"), bool)
        and (
            subject is None
            or (
                isinstance(subject, str)
                and subject.startswith(f"{LIGHTDASH}:")
                and len(subject) <= MAX_NAME
            )
        )
    )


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
        summary = ReaderSummary(tool=LIGHTDASH, analysed=False, reason=NOT_READ)
    return {
        "tool": LIGHTDASH,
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
