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

The SQL was parsed in the reader's child process, which hands on what each expression names
(``sql``): the linker finds the names in the graph, and parses nothing (LP-1l6). SQL the child did
not read is an unknown too: the files were read with another manifest, which is read again when
the new one arrives, or with none.

**Charts** are consumers, ``lightdash:chart.<slug>``, that ``consume`` each field they use. A field
ID is ``<table>_<field>``, split at the longest table name the chart's explore has: its base table,
and each join's alias. A chart's custom metrics and dimensions read the fields they are built on.
**Dashboards** are consumers, ``lightdash:dashboard.<slug>``: each chart of their tiles, and each
chart that belongs to them (``dashboardSlug``), is ``part_of`` them (D-f), and they consume the
fields their filters target.

A chart on a model this project does not have reads nothing of it; it is not a node, and the
summary counts it (``unlinked``), as a dashboard of only such charts. A dashboard with a tile whose
chart is not among those read, made in Lightdash and not kept in the repository, say, is a node,
with a ``service_object`` unknown that names those charts: what they read cannot be known
(LP-zii). An unknown about a chart that
cannot be read, a SQL chart or one on a virtual view, or about a whole file, is in every review,
as a Looker view's is whose table cannot be known (task 9.3). An entry of ``lineage.yml``'s
``consumers`` with a Lightdash ID takes its node's place (``declared.link_owned``).
"""

from __future__ import annotations

import posixpath
from collections import defaultdict
from collections.abc import Iterable, Iterator, Mapping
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
    weakest,
)
from lineagepilot_core.parsers.sql_lineage import sqlglot_dialect
from lineagepilot_core.readers.common.categories import UnknownCategory, explanation, label
from lineagepilot_core.readers.common.declared import link_owned_in_steps
from lineagepilot_core.readers.common.folders import WORKSPACE
from lineagepilot_core.readers.common.records import (
    CATEGORIES,
    MAX_NAME,
    answered,
    subject_of,
    well_formed_unknown,
)
from lineagepilot_core.readers.common.references import References
from lineagepilot_core.readers.common.scan_file import each, objects, strings
from lineagepilot_core.readers.common.summary import clip, links_to_dbt
from lineagepilot_core.readers.common.unlink import remove_nodes_in_steps
from lineagepilot_core.readers.lightdash.ids import chart_id, dashboard_id, field_id, table_id
from lineagepilot_core.readers.lightdash.sql import (
    MAX_SQL_CHARS,
    REFERENCE,
    TABLE_COLUMN,
    TABLE_PREFIX,
)
from lineagepilot_core.readers.lightdash.tables import (
    Dimension,
    Join,
    Metric,
    Table,
    tables_in_steps,
)
from lineagepilot_core.steps import Steps, finish

LIGHTDASH_ORIGINS = frozenset({Origin.LIGHTDASH})
FILE_KINDS = ("charts", "dashboards", "virtual_views", "over_cap")
NOT_READ = "the Lightdash files were not read"
TABLE, CHART, DASHBOARD = "table", "chart", "dashboard"
# How many of a dashboard's charts not in the workspace its unknown names (LP-zii)
_UNSEEN_SHOWN = 5
_SUBKINDS = {TABLE: TABLE, CHART: CHART, DASHBOARD: DASHBOARD}
_MAX_PROBLEMS = 100
# About a millisecond's work a step at 5,000 models
_TABLES_A_STEP = 200
NOT_READ_SQL = "the SQL was not read: the Lightdash files were read with another manifest, or none"
_RESOLVED = ColumnLineageStatus(LineageState.RESOLVED)


def unlink_lightdash(graph: MetadataGraph) -> None:
    """Remove everything an earlier read added, leaving the dbt graph as it was indexed."""
    finish(_unlink_in_steps(graph))
    graph.readers.pop(LIGHTDASH, None)


def _unlink_in_steps(graph: MetadataGraph) -> Steps[None]:
    """What ``unlink_lightdash`` takes out, but its summary, a few nodes at a step."""
    yield from remove_nodes_in_steps(
        graph, [n.id for n in graph.nodes.values() if n.tool == LIGHTDASH]
    )
    yield
    graph.unresolved = [u for u in graph.unresolved if not _ours(u)]
    graph.unknown_scope = {u: s for u, s in graph.unknown_scope.items() if not _ours(u)}


def _ours(unknown: Unresolved) -> bool:
    if unknown.evidence.origin is Origin.ANNOTATION:
        return unknown.subject.startswith(f"{LIGHTDASH}:")
    return unknown.evidence.origin in LIGHTDASH_ORIGINS


def mark_not_analysed(graph: MetadataGraph, reason: str) -> None:
    """Say why this graph has nothing from Lightdash, so nobody reads that as "nothing reads it"."""
    unlink_lightdash(graph)
    graph.readers[LIGHTDASH] = ReaderSummary(tool=LIGHTDASH, analysed=False, reason=reason)


def link_lightdash(graph: MetadataGraph, scan: Mapping[str, Any]) -> ReaderSummary:
    """Replace the graph's Lightdash part with this read's. See ``scan_lightdash`` for the input."""
    return finish(link_lightdash_in_steps(graph, scan))


def link_lightdash_in_steps(
    graph: MetadataGraph, scan: Mapping[str, Any], reading: str | None = None
) -> Steps[ReaderSummary]:
    """``link_lightdash``, a step at a time (``Reader.link_in_steps``)."""
    graph.readers.pop(LIGHTDASH, None)
    if reading is not None:
        graph.readers[LIGHTDASH] = ReaderSummary(tool=LIGHTDASH, analysed=False, reason=reading)
    yield from _unlink_in_steps(graph)
    project = scan.get("project")
    project = project if isinstance(project, str) and project else "."
    hashes = scan.get("hashes") if isinstance(scan.get("hashes"), dict) else {}
    annotations = scan.get("annotations") if isinstance(scan.get("annotations"), dict) else {}
    acknowledged = objects(annotations.get("acknowledged"))
    linker = _Linker(graph, project, hashes, acknowledged)
    yield from linker.read_sql(scan.get("dialect"), each(scan.get("sql")))
    yield from linker.prepare()
    # Each list is taken a record at a time, and not kept: from a scan file, it is decoded a
    # batch at a time as it is taken, and the charts again for their second pass (LP-ey9)
    yield from linker.tables(_slugged(scan, "charts"))
    yield from linker.charts(_slugged(scan, "charts"))
    yield from linker.dashboards(_slugged(scan, "dashboards"))
    for record in each(scan.get("unknowns")):
        yield
        if _well_formed(record) and not answered(record, acknowledged):
            linker.unknown(record)
    file = annotations.get("file") if isinstance(annotations.get("file"), str) else None
    declared = yield from link_owned_in_steps(
        graph,
        objects(annotations.get("consumers")),
        LIGHTDASH,
        Origin.LIGHTDASH,
        linker.path(file) if file else None,
        linker.references,
        _SUBKINDS,
    )
    files = scan.get("files") if isinstance(scan.get("files"), dict) else {}
    count = sum(len(strings(files.get(kind))) for kind in FILE_KINDS)
    paths = tuple(strings(scan.get("paths")))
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
    yield
    ours = [n for n in graph.nodes.values() if n.tool == LIGHTDASH]
    summary = ReaderSummary(
        tool=LIGHTDASH,
        analysed=analysed,
        reason=reason,
        paths=paths,
        files=count,
        consumers=sum(n.kind is NodeKind.CONSUMER for n in ours),
        links=links_to_dbt(graph, ours),
        unknowns=sum(1 for u in graph.unresolved if _ours(u)),
        problems=tuple(strings(scan.get("problems"))[:_MAX_PROBLEMS]),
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


@dataclass(frozen=True, slots=True)
class _Name:
    """One name an expression of SQL reads, as the child process read it (``sql``): a field, or
    a column, of another alias's if ``table`` is given, written as ``text``."""

    field: str | None = None
    column: str | None = None
    table: str | None = None
    text: str | None = None


@dataclass(frozen=True, slots=True)
class _Error:
    """SQL the child process could not read."""

    category: UnknownCategory
    reason: str


_Read = tuple[_Name, ...] | _Error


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
        self.all: dict[str, Table] = {}  # every table, by name: ``prepare`` finds them
        self.nodes: dict[str, Table] = {}  # the tables that are nodes, by name
        self.explores: dict[str, tuple[Table, dict[str, Table]]] = {}
        self.explore_joins: dict[str, list[Join]] = {}  # each explore's joins, by its name
        self.chart_explores: dict[str, list[str]] = {}  # each chart's queries' explores
        self.unresolved: defaultdict[str, int] = defaultdict(int)
        self.unknown_charts: set[str] = set()
        # Every chart read, a node or not: a dashboard's tile may name one that is not (LP-zii)
        self.chart_slugs: set[str] = set()
        self.unlinked = 0
        self.meta_tables = 0
        # What each expression of SQL reads, as the child process read it (``sql``)
        self.sql: dict[str, _Read] = {}

    def read_sql(self, dialect: Any, records: Iterable[dict[str, Any]]) -> Steps[None]:
        """What the child process found each expression reads, if it read them in the graph's
        dialect: in another, a name can mean something else."""
        if dialect != self.dialect:
            return
        for n, record in enumerate(records):
            if n % _TABLES_A_STEP == 0:
                yield
            read = _read(record)
            if read is not None:
                self.sql[record["sql"]] = read

    def prepare(self) -> Steps[None]:
        """Every table the project's models make, and every explore."""
        self.all = yield from tables_in_steps(self.graph)
        for n, table in enumerate(self.all.values()):
            if n % _TABLES_A_STEP == 0:
                yield
            self.explores.setdefault(table.name, (table, self._tables_of(table, table.joins)))
            self.explore_joins.setdefault(table.name, table.joins)
            for name, joins in table.explores.items():
                self.explores.setdefault(name, (table, self._tables_of(table, joins)))
                self.explore_joins.setdefault(name, joins)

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

    def tables(self, charts: Iterable[dict[str, Any]]) -> Steps[None]:
        # By D-i, a chart on a model makes it a table: its main query's explore, or a merged one's
        named = []
        for n, chart in enumerate(charts):
            if n % _TABLES_A_STEP == 0:
                yield
            if chart.get("unknown") is not True:
                named.append(chart.get("explore"))
            named += [m.get("explore") for m in objects(chart.get("merged"))]
        used = {
            self.explores[e][0].name for e in named if isinstance(e, str) and e in self.explores
        }
        yield
        for name in sorted(self.all):
            table = self.all[name]
            if table.lightdash or name in used:
                self.nodes[name] = table
                self.meta_tables += int(table.lightdash)
        for table in self.nodes.values():
            yield
            self._table_node(table)
        for table in self.nodes.values():
            yield
            self._table_reads(table)
        yield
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
                _Target(target.ref, target.node, weakest(target.confidence, sure)),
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
        if found := TABLE_COLUMN.fullmatch(sql):
            # The column, named outright: as sure as the caller says its SQL is
            return [self._model_column(current, found.group(1), Confidence.DECLARED)]
        if len(sql) > MAX_SQL_CHARS:
            raise _Unreadable(
                UnknownCategory.LIMIT,
                f"the SQL is over {MAX_SQL_CHARS:,} characters, and was not read",
            )
        if sql.startswith(TABLE_PREFIX):
            # A column whose name is not a word, named outright, as ``tables`` writes the SQL of
            # a column's dimension that has none of its own: no SQL is read for it
            target = column_id(current.node.id, sql[len(TABLE_PREFIX) :], self.adapter)
            if target in self.graph.columns:
                return [_Target(target, current.node.id, Confidence.DECLARED)]
        read = self.sql.get(sql)
        if read is None:
            raise _Unreadable(UnknownCategory.SQL, NOT_READ_SQL)
        if isinstance(read, _Error):
            raise _Unreadable(read.category, read.reason)
        out: list[_Target] = []
        for name in read:
            if name.field is not None:
                target = self._named(name.field, current, tables)
                if target is not None:
                    out.append(target)
            elif name.table is None or name.table.lower() == current.name.lower():
                if name.column:
                    out.append(self._model_column(current, name.column, Confidence.INFERRED))
            else:
                raise _Unreadable(
                    UnknownCategory.NOT_LITERAL,
                    f"{name.text} names the table alias {name.table!r}, "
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
        named = _field_named(table, field)
        if isinstance(named, Metric):
            return self._metric(table, named)
        if named is not None:
            return self._dimension(table, named)
        if (guessed := table.guess(field)) is not None:
            return self._dimension(table, guessed, Confidence.HEURISTIC)
        raise _Unreadable(
            UnknownCategory.NOT_LITERAL, f"${{{name}}} names no dimension or metric of {table.name}"
        )

    def _dimension(
        self, table: Table, dimension: Dimension, sure: Confidence = Confidence.DECLARED
    ) -> _Target | None:
        """A dimension's target; ``sure`` is ``heuristic`` for an interval of a dimension whose
        type only the warehouse gives (LP-kpl)."""
        if not dimension.custom:
            return self._model_column(table, dimension.column or dimension.key, sure)
        if table.name not in self.nodes:  # pragma: no cover - a custom field makes a table a node
            return None
        return _Target(field_id(table.name, dimension.name), table_id(table.name), sure)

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

    def charts(self, records: Iterable[dict[str, Any]]) -> Steps[None]:
        for record in records:
            yield
            slug = record["slug"]
            self.chart_slugs.add(slug)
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
        skip = set(strings(record.get("calculations")))
        for read in objects(record.get("fields")):
            self._field_id(node_id, read, base, tables, custom, skip, record)
        for read in objects(record.get("references")):
            name = read.get("name")
            if isinstance(name, str) and _located_line(read):
                self._chart_reference(node_id, name, read, base, tables, record)
        self.chart_explores[node_id] = [explore]
        self._join_reads(node_id, explore, self._uses(record, base, tables))
        for merged in objects(record.get("merged")):
            other = merged.get("explore")
            if not isinstance(other, str) or other not in self.explores:
                continue  # a query on another project's model
            other_base, other_tables = self.explores[other]
            for read in objects(merged.get("fields")):
                self._field_id(node_id, read, other_base, other_tables, {}, skip, record)
            self.chart_explores[node_id].append(other)
            seen: set[tuple[str, str]] = set()
            used = set().union(
                *(
                    self._field_tables(read["id"], other_tables, other_tables, seen)
                    for read in objects(merged.get("fields"))
                    if isinstance(read.get("id"), str)
                )
            )
            self._join_reads(node_id, other, used)

    def _custom(
        self, node_id: str, record: dict[str, Any], base: Table, tables: dict[str, Table]
    ) -> dict[str, list[_Target]]:
        """A chart's custom metrics and dimensions, by field ID, with what each reads."""
        found: dict[str, list[_Target]] = {}
        for metric in objects(record.get("custom_metrics")):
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
        for dimension in objects(record.get("custom_dimensions")):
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
        """A field ID's target: see ``_field``."""
        found = _field(identity, tables)
        if found is None:
            return None
        name, named, sure = found
        if isinstance(named, Metric):
            return self._metric(tables[name], named)
        return self._dimension(tables[name], named, sure)

    # What a query joins (LP-l40e)

    def _uses(self, record: dict[str, Any], base: Table, tables: dict[str, Table]) -> set[str]:
        """The tables of a chart's explore, by the names its field IDs give them, that the fields
        of its main query name, as Lightdash compiles each field's ``tablesReferences``: the
        fields' own tables, and the tables their SQL names, the custom fields' included."""
        seen: set[tuple[str, str]] = set()
        used: set[str] = set()
        for read in objects(record.get("fields")):
            if isinstance(read.get("id"), str):
                used |= self._field_tables(read["id"], tables, tables, seen)
        for read in objects(record.get("references")):
            if isinstance(read.get("name"), str):
                used |= self._name_tables(read["name"], base.name, tables, seen)
        for field in (
            *objects(record.get("custom_metrics")),
            *objects(record.get("custom_dimensions")),
        ):
            table = field.get("table") if isinstance(field.get("table"), str) else base.name
            if table not in tables:
                continue
            used.add(table)
            if isinstance(field.get("sql"), str):
                used |= self._sql_tables(field["sql"], table, tables, seen)
            if isinstance(field.get("base"), str):  # a custom metric's
                used |= self._name_tables(field["base"], table, tables, seen)
            if isinstance(field.get("dimension"), str):  # a custom bin's
                used |= self._field_tables(field["dimension"], tables, tables, seen)
        return used

    def _field_tables(
        self,
        identity: str,
        split: dict[str, Table],
        tables: dict[str, Table],
        seen: set[tuple[str, str]],
    ) -> set[str]:
        """The tables a field ID names, split by the tables of ``split``: see ``_name_tables``."""
        found = _field(identity, split)
        if found is None:
            return set()
        name, named, _ = found
        return self._named_tables(name, named, tables, seen)

    def _name_tables(
        self, name: str, current: str, tables: dict[str, Table], seen: set[tuple[str, str]]
    ) -> set[str]:
        """The tables ``${name}`` in the table ``current`` names: the table of the field it is,
        and those that field's SQL names in turn (``compileDimensionReference`` at 3.240.3)."""
        alias: str | None = current
        field = name
        if "." in name:
            prefix, _, field = name.partition(".")
            alias = prefix if prefix in tables else _alias_of(prefix, tables)
        if alias is None:
            return set()
        named = _field_named(tables[alias], field)
        if named is None or (alias, field) in seen:
            return {alias}
        seen.add((alias, field))
        return self._named_tables(alias, named, tables, seen)

    def _named_tables(
        self,
        alias: str,
        named: Dimension | Metric,
        tables: dict[str, Table],
        seen: set[tuple[str, str]],
    ) -> set[str]:
        found = {alias} | self._sql_tables(named.sql, alias, tables, seen)
        for name in named.filters if isinstance(named, Metric) else ():
            found |= self._name_tables(name, alias, tables, seen)
        return found

    def _sql_tables(
        self, sql: str | None, current: str, tables: dict[str, Table], seen: set[tuple[str, str]]
    ) -> set[str]:
        """The tables that ``sql``, in the table ``current``, names with ``${...}``. Lightdash finds
        them by that pattern, so no SQL is parsed for it."""
        found = {current}
        if sql is None or len(sql) > MAX_SQL_CHARS:
            return found
        for name in REFERENCE.findall(sql):
            if name != "TABLE":
                found |= self._name_tables(name, current, tables, seen)
        return found

    def _joined(self, explore: str, used: set[str]) -> list[Table]:
        """The tables that a query of ``explore`` using the tables ``used`` joins besides them:
        each that a joined table's ``sql_on`` names, and so on, and each joined ``always``
        (``getJoinsSQL`` and ``getJoinedTables`` at 3.240.3)."""
        base, tables = self.explores[explore]
        joins = {j.alias: j for j in self.explore_joins.get(explore, ()) if j.alias in tables}
        found, todo = set(used), sorted(used)
        seen: set[tuple[str, str]] = set()
        while todo:
            join = joins.get(todo.pop())
            if join is None or join.sql_on is None:
                continue
            for alias in sorted(self._sql_tables(join.sql_on, join.alias, tables, seen) - found):
                found.add(alias)
                todo.append(alias)
        found |= {alias for alias, join in joins.items() if join.always}
        found |= self._filtered(base, explore, joins)
        return [tables[alias] for alias in sorted(found - used - {base.name})]

    @staticmethod
    def _filtered(base: Table, explore: str, joins: dict[str, Join]) -> set[str]:
        """The joins that what filters every query of ``explore`` names (LP-aamy): each table
        that its ``sql_where`` names as ``${<table>.<field>}``, and each that a required or default
        filter's ``<table>.<field>`` does. Lightdash joins them after the ``sql_on`` closure, so
        what their own ``sql_on`` names is not joined for them (``getJoinsSQL`` at 3.240.3)."""
        filters = base.filters.get(explore)
        if filters is None:
            return set()
        named = [field.split(".") for field in filters.fields]
        found = {parts[0] for parts in named if len(parts) == 2}
        sql = filters.sql_where
        if sql is not None and len(sql) <= MAX_SQL_CHARS:
            found |= {name.split(".")[0] for name in REFERENCE.findall(sql) if "." in name}
        return found & joins.keys()

    def _join_reads(self, node_id: str, explore: str, used: set[str]) -> None:
        """``node_id`` reads the models a query of ``explore`` joins besides those its fields are
        on. What their joins say is in the base table's file, so the read is ``inferred`` there."""
        base, _ = self.explores[explore]
        for table in self._joined(explore, used):
            if self.graph.edge(EdgeKind.CONSUMES, node_id, table.node.id) is None:
                evidence = self._manifest_evidence(base, Confidence.INFERRED)
                self.graph.add_edge(EdgeKind.CONSUMES, node_id, table.node.id, evidence)

    # Dashboards

    def dashboards(self, records: Iterable[dict[str, Any]]) -> Steps[None]:
        yield
        belongs: defaultdict[str, list[str]] = defaultdict(list)
        for node in self.graph.nodes.values():
            if node.tool == LIGHTDASH and node.subkind == CHART:
                slug = node.properties.get("dashboard")
                if isinstance(slug, str):
                    belongs[slug].append(node.id)
        for record in records:
            yield
            slug = record["slug"]
            node_id = dashboard_id(slug)
            if node_id in self.graph.nodes:  # pragma: no cover - the child process reads one
                continue
            tiles = [c for c in objects(record.get("charts")) if isinstance(c.get("slug"), str)]
            charts = [
                (chart_id(c["slug"]), c) for c in tiles if chart_id(c["slug"]) in self.graph.nodes
            ]
            unseen = [c for c in tiles if c["slug"] not in self.chart_slugs]
            filters = [
                f
                for f in objects(record.get("filters"))
                if isinstance(f.get("field"), str) and isinstance(f.get("table"), str)
            ]
            ours = [f for f in filters if self._filter_table(f["table"]) is not None]
            if not charts and not belongs.get(slug) and not ours and not unseen:
                self.unlinked += 1
                continue
            self._consumer(node_id, record.get("name") or slug, DASHBOARD, record)
            if unseen:
                self._unseen(node_id, record, unseen)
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
                self._filter_joins(node_id, rule, [c for c, _ in charts] + belongs.get(slug, []))
            if unseen and not charts and not belongs.get(slug) and not ours:
                self.graph.consumer_lineage[node_id] = ColumnLineageStatus(
                    LineageState.UNKNOWN, "its charts are not in the workspace"
                )
            else:
                self.graph.consumer_lineage[node_id] = self._status(node_id)

    def _unseen(self, node_id: str, record: dict[str, Any], tiles: list[dict[str, Any]]) -> None:
        """The unknown of a dashboard whose tiles name charts that are not among those read. What
        they read may be anything, so it is in every review, as a chart's whose SQL is not read."""
        names = sorted({tile["slug"] for tile in tiles})
        shown = ", ".join(names[:_UNSEEN_SHOWN]) + (", …" if len(names) > _UNSEEN_SHOWN else "")
        what = "a chart" if len(names) == 1 else "charts"
        place = tiles[0]
        self.unresolved[node_id] += 1
        line = place.get("line") if isinstance(place.get("line"), int) else record.get("line", 1)
        if self._answered(record["file"], line):
            return
        evidence = self._file_evidence(record, place, Confidence.HEURISTIC)
        path = evidence.location.path if evidence.location else record["file"]
        reason = (
            f"{path}:{line}: its tiles show {what} not in the workspace, {shown}, which may be "
            f"kept in Lightdash itself. {explanation(UnknownCategory.SERVICE_OBJECT)}"
        )
        unresolved = Unresolved(node_id, names[0], reason, evidence)
        self.graph.add_unresolved(unresolved)
        self.graph.unknown_scope[unresolved] = None

    def _filter_joins(self, node_id: str, rule: dict[str, Any], charts: list[str]) -> None:
        """A dashboard filter is added to the query of each chart whose explore has its table, and
        Lightdash joins what a filter's field names, as a chart's (LP-l40e)."""
        done: set[str] = set()
        for chart in charts:
            for explore in self.chart_explores.get(chart, ()):
                _, tables = self.explores[explore]
                if explore in done or rule["table"] not in tables:
                    continue
                done.add(explore)
                split = {rule["table"]: tables[rule["table"]]}
                used = self._field_tables(rule["field"], split, tables, set())
                self._join_reads(node_id, explore, used)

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
                f"{path}:{line}: {clip(error.reason)}. {explanation(error.category)}",
                evidence,
            )
        )

    def _answered(self, file: str, line: int | None) -> bool:
        return answered({"file": file, "line": line}, self.acknowledged)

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
            reason=f"{path}:{record['line']}: {clip(record['reason'])}. {explanation(category)}",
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


def _field(
    identity: str, tables: dict[str, Table]
) -> tuple[str, Dimension | Metric, Confidence] | None:
    """A field ID, ``<table>_<field>``, split at the longest table name that has the field; else at
    the longest whose dimension of no known type would have it as an interval, ``heuristic``."""
    splits = [
        (name, identity[len(name) + 1 :].replace("__", "."))
        for name in sorted(tables, key=len, reverse=True)
        if identity.startswith(f"{name}_")
    ]
    for name, field in splits:
        dimension = tables[name].dimension(field)
        if dimension is not None:
            return name, dimension, Confidence.DECLARED
        if field in tables[name].metrics:
            return name, tables[name].metrics[field], Confidence.DECLARED
    for name, field in splits:
        if (guessed := tables[name].guess(field)) is not None:
            return name, guessed, Confidence.HEURISTIC
    return None


def _field_named(table: Table, field: str) -> Dimension | Metric | None:
    """What ``${field}`` names in ``table``: a dimension, without regard to case or as an
    interval, or else a metric."""
    dimension = (
        table.dimensions.get(field)
        or next((d for k, d in table.dimensions.items() if k.lower() == field.lower()), None)
        or table.intervals.get(field)
    )
    return dimension if dimension is not None else table.metrics.get(field)


def _alias_of(name: str, tables: dict[str, Table]) -> str | None:
    """The name an explore gives the table ``name``, by its alias or its own name."""
    return next((alias for alias, table in tables.items() if table.name == name), None)


def _quoted(text: str) -> str:
    text = " ".join(text.split())
    return text if len(text) <= 200 else text[:199] + "…"


def _line(record: dict[str, Any]) -> int:
    line = record.get("line")
    return line if isinstance(line, int) and not isinstance(line, bool) and line > 0 else 1


def _located_line(record: dict[str, Any]) -> bool:
    return isinstance(record.get("line"), int) and not isinstance(record.get("line"), bool)


def _read(record: dict[str, Any]) -> _Read | None:
    """One record of the scan's ``sql``, checked; None if it is not one."""
    sql = record.get("sql")
    if not isinstance(sql, str) or len(sql) > MAX_SQL_CHARS:
        return None
    if "reads" not in record:
        category, reason = record.get("category"), record.get("reason")
        if category in CATEGORIES and isinstance(reason, str):
            return _Error(UnknownCategory(category), clip(reason) or "")
        return None
    reads = record["reads"]
    if not isinstance(reads, list):
        return None
    names = []
    for item in reads:
        name = _name(item)
        if name is None:
            return None
        names.append(name)
    return tuple(names)


def _name(item: Any) -> _Name | None:
    if not isinstance(item, dict):
        return None
    if isinstance(item.get("field"), str):
        return _Name(field=item["field"])
    column, table, text = item.get("column"), item.get("table"), item.get("text")
    if not isinstance(column, str):
        return None
    if table is None:
        return _Name(column=column)
    if isinstance(table, str) and isinstance(text, str):
        return _Name(column=column, table=table, text=clip(text))
    return None


def _slugged(scan: Mapping[str, Any], key: str) -> Iterator[dict[str, Any]]:
    """The records of one of the scan's lists that have a slug, one at a time."""
    return (record for record in each(scan.get(key)) if _named(record, "slug"))


def _named(record: dict[str, Any], key: str) -> bool:
    value = record.get(key)
    return (
        isinstance(value, str)
        and 0 < len(value) <= MAX_NAME
        and isinstance(record.get("file"), str)
        and 0 < len(record["file"]) <= MAX_NAME
    )


def _well_formed(record: dict[str, Any]) -> bool:
    """An unknown from the child process, about one of the reader's IDs or none."""
    return well_formed_unknown(record) and subject_of(record, LIGHTDASH)
