"""One read of a workspace's Power BI semantic models and reports, as JSON (tasks 9.6 and 9.7).

It runs in the reader's child process, with its time and memory limits (``readers.contract``).
Nothing in the files is run: TMDL is read line by line (``tmdl``), ``model.bim`` with the shared
JSON loader (``model``), M is followed step by step and never evaluated (``m_sources``), and DAX
is read for the names it gives (``dax``).

1. **Discovery** (``discovery``): each ``*.SemanticModel`` and ``*.Report`` folder in the
   setting's folders, with their files, and each ``.pbix`` file, which is never read.
2. **The model** (``model``): its tables, columns, measures, partitions and shared expressions.
3. **What each table reads**: its partitions' M, to tables by name (``[database, schema,
   table]``), with each column's source; a native query's SQL, parsed in its connector's dialect,
   to the tables it reads and the table columns each output column comes from
   (``sql_columns``); and DAX, to the model's own columns, measures and tables.
4. **Reports** (``report``): each report's pages, with the fields of its model each reads. The
   measures a PBIR report defines are added to its model's tables, each read as a model's measure
   is, with the report's other measures (LP-hd1).

The linker matches the names to dbt's relations (``readers.common.references``). Paths in the
result are relative to the workspace; the linker makes them relative to the project.
"""

from __future__ import annotations

import copy
import hashlib
import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import POWERBI
from lineagepilot_core.parsers.data_flow_annotations import DataFlowAnnotationLoader
from lineagepilot_core.parsers.sql_lineage import short_error
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import read_capped, to_posix
from lineagepilot_core.readers.common.sql_columns import trace_columns
from lineagepilot_core.readers.common.workspace import load_annotations, project_and_workspace
from lineagepilot_core.readers.powerbi import dax
from lineagepilot_core.readers.powerbi.discovery import (
    BIM_SIZE_CAP,
    DEFAULT_PATHS,
    LEGACY,
    PBIR_SIZE_CAP,
    TMDL_SIZE_CAP,
    Report,
    discover,
)
from lineagepilot_core.readers.powerbi.discovery import (
    Model as FoundModel,
)
from lineagepilot_core.readers.powerbi.m_sources import Interpreter, Read, Source, Unknown
from lineagepilot_core.readers.powerbi.model import (
    CALCULATED,
    DATA,
    MEASURE,
    TABLE_COLUMN,
    Field,
    Model,
    ModelError,
    Table,
    from_bim,
    from_tmdl,
)
from lineagepilot_core.readers.powerbi.report import ReportMeasures, Reports
from lineagepilot_core.readers.powerbi.tmdl import Expression, TmdlError, TmdlObject, parse

# Model files read in all, in one workspace
MAX_TOTAL = 64 * 1024 * 1024
# Native SQL parsed in one read, in characters, as for LookML's derived tables
MAX_SQL_TOTAL = 16 * 1024 * 1024
# Native SQL whose columns are traced in one read
MAX_TRACED_TOTAL = 8 * 1024 * 1024


def scan_powerbi(
    project_root: str | Path,
    workspace: str | Path | None = None,
    paths: Iterable[Any] = DEFAULT_PATHS,
    manifest: str | Path | None = None,
) -> dict[str, Any]:
    """The workspace's Power BI semantic models and reports, for this dbt project, as JSON: read
    it with ``link_powerbi``. ``manifest`` is not read here: the linker reads the graph's."""
    root, space = project_and_workspace(project_root, workspace)
    found = discover(space, paths)
    scan = _Scan(space)
    models = [m for found_model in found.models if (m := scan.model(found_model)) is not None]
    reader = Reports(scan.read, scan.report_bytes, scan.whole_file)
    reports = [r for found_report in found.reports if (r := scan.report(reader, found_report))]
    for defined in reader.measures:
        scan.report_measures(models, defined)
    for path in found.pbix:
        scan.whole_file(
            UnknownCategory.BINARY_FILE,
            "the file is a Power BI Desktop file (.pbix), which the reader does not read",
            path,
            1,
        )
    return {
        "tool": POWERBI,
        "project": to_posix(os.path.relpath(root, space)),
        "paths": found.paths,
        "files": found.to_json(),
        "hashes": scan.hashes,
        "models": models,
        "reports": reports,
        "unknowns": sorted(
            scan.unknowns.values(),
            key=lambda u: (u["file"], u["line"], u["category"], u["reason"]),
        ),
        "annotations": _annotations(root, space),
        "problems": found.problems + scan.problems + reader.problems(),
    }


class _Scan:
    def __init__(self, space: str) -> None:
        self.space = space
        self.hashes: dict[str, str] = {}
        self.unknowns: dict[tuple[Any, ...], dict[str, Any]] = {}
        self.problems: list[str] = []
        self.total = 0
        self.parsed = 0
        self.traced = 0
        self.names: dict[str, str] = {}
        # The models read, by folder, for the reports that read them (task 9.7), and their
        # readers, for the measures a report defines (LP-hd1)
        self.read: dict[str, Model] = {}
        self.readers: dict[str, _ModelReader] = {}
        self.report_files: dict[str, bytes | None] = {}

    def whole_file(self, category: UnknownCategory, reason: str, file: str, line: int) -> None:
        """An unknown about a file, or a model, not read: it may hold any table."""
        record = {
            "category": category.value,
            "reason": reason,
            "file": file,
            "line": line,
            "subject": None,
            "whole_file": True,
        }
        self.unknowns.setdefault((category.value, file, line, reason), record)

    # Models

    def model(self, found: FoundModel) -> dict[str, Any] | None:
        for path in found.over_cap:
            cap = TMDL_SIZE_CAP if path.endswith(".tmdl") else BIM_SIZE_CAP
            self.whole_file(
                UnknownCategory.LIMIT,
                f"the file is over {cap // 2**20} MB, and was not read",
                path,
                1,
            )
        first = found.tmdl[0] if found.tmdl else found.bim
        if first is None:
            return None  # only files over the cap
        key = found.name.lower()
        if key in self.names:
            self.whole_file(
                UnknownCategory.NOT_LITERAL,
                f"the semantic model {found.name!r} has the name of the one in "
                f"{self.names[key]}, and only that one is read",
                first,
                1,
            )
            return None
        self.names[key] = found.folder
        try:
            model = self._read(found)
        except ModelError as error:
            self.whole_file(
                UnknownCategory.LIMIT if error.limit else UnknownCategory.SYNTAX_ERROR,
                error.message,
                error.file,
                error.line,
            )
            return None
        if model is None:
            return None
        self.read[found.folder] = model
        reader = self.readers[found.folder] = _ModelReader(self, model)
        return reader.read()

    # Reports

    def report(self, reader: Reports, found: Report) -> dict[str, Any] | None:
        for path in found.over_cap:
            cap = BIM_SIZE_CAP if path.endswith(f"/{LEGACY}") else PBIR_SIZE_CAP
            self.whole_file(
                UnknownCategory.LIMIT,
                f"the file is over {cap // 2**20} MB, and was not read",
                path,
                1,
            )
        return reader.report(found)

    def report_measures(self, models: list[dict[str, Any]], defined: ReportMeasures) -> None:
        """The measures one report defines, as measures of its model's tables: each reads what
        its DAX names, of the model and of the report's other measures. A measure that two reports
        on one model define reads what either's DAX does."""
        # The report found its model among those read, each of which has a record and a reader
        model = next(m for m in models if m["folder"] == defined.folder)
        base = self.readers[defined.folder]
        reader = copy.copy(base)
        fields = []
        for measure in defined.measures:
            table = base.tables[measure.table.lower()]
            expression = Expression(measure.expression, measure.line)
            item = Field(measure.name, MEASURE, measure.file, measure.line, None, expression)
            item.type = measure.type
            fields.append((table, item))
        reader.measures = {**base.measures, **{f.name.lower(): (t, f) for t, f in fields}}
        records = {t["name"]: t for t in model["tables"]}
        for table, item in fields:
            column = _compact(reader._column(table, item, [], ([], [])))
            columns = records[table.name].setdefault("columns", [])
            same = next((c for c in columns if c.get("name") == item.name), None)
            if same is None:
                columns.append(column)
                continue
            for key in ("refs", "tables", "unknowns"):
                merged = same.setdefault(key, [])
                merged += [v for v in column.get(key, []) if v not in merged]
                if not merged:
                    del same[key]

    def report_bytes(self, path: str) -> bytes | None:
        """A report's file, read once however often it is asked for."""
        if path not in self.report_files:
            cap = BIM_SIZE_CAP if path.endswith(f"/{LEGACY}") else PBIR_SIZE_CAP
            self.report_files[path] = self._bytes(path, cap)
        return self.report_files[path]

    def _read(self, found: FoundModel) -> Model | None:
        if found.bim is not None:
            data = self._bytes(found.bim, BIM_SIZE_CAP)
            return from_bim(found.name, found.folder, found.bim, data) if data is not None else None
        roots: list[tuple[str, TmdlObject]] = []
        for path in found.tmdl:
            data = self._bytes(path, TMDL_SIZE_CAP)
            if data is None:
                continue
            try:
                roots.append((path, parse(data.decode("utf-8"))))
            except UnicodeDecodeError:
                self.whole_file(UnknownCategory.SYNTAX_ERROR, "the file is not UTF-8 text", path, 1)
            except TmdlError as error:
                self.whole_file(
                    UnknownCategory.LIMIT if error.limit else UnknownCategory.SYNTAX_ERROR,
                    error.message,
                    path,
                    error.line,
                )
        if not roots:
            return None
        return from_tmdl(found.name, found.folder, roots)

    def _bytes(self, path: str, cap: int) -> bytes | None:
        if self.total >= MAX_TOTAL:
            self.whole_file(
                UnknownCategory.LIMIT,
                f"the workspace has over {MAX_TOTAL // 2**20} MB of Power BI models and reports, "
                "and this file was not read",
                path,
                1,
            )
            return None
        data = read_capped(os.path.join(self.space, path), cap, self.space)
        if data is None:
            self.problems.append(f"{path} could not be read")
            return None
        self.total += len(data)
        self.hashes[path] = hashlib.sha256(data).hexdigest()
        return data


class _ModelReader:
    """What each table of one model reads."""

    def __init__(self, scan: _Scan, model: Model) -> None:
        self.scan = scan
        self.model = model
        self.interpreter = Interpreter(model)
        self.tables = {t.name.lower(): t for t in model.tables}
        self.columns = {
            t.name.lower(): {f.name.lower(): f for f in t.fields if f.kind != MEASURE}
            for t in model.tables
        }
        # The tables with a column of each name, in the model's order: searched for each bare name
        # that is not found, tables times names was a stall (LP-257.3.2)
        self.owners: dict[str, list[str]] = {}
        for t in model.tables:
            for column in self.columns[t.name.lower()]:
                self.owners.setdefault(column, []).append(t.name)
        self.measures: dict[str, tuple[Table, Field]] = {}
        for table in model.tables:
            for item in table.fields:
                if item.kind == MEASURE:
                    self.measures.setdefault(item.name.lower(), (table, item))

    def read(self) -> dict[str, Any]:
        model = self.model
        return {
            "name": model.name,
            "folder": model.folder,
            "file": model.file,
            "line": model.line,
            "format": model.format,
            "compatibility_level": model.compatibility,
            "tables": [self._table(t) for t in model.tables],
        }

    def _table(self, table: Table) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": table.name,
            "file": table.file,
            "line": table.line,
            "reads": [],
            "unknowns": [],
            "not_dbt": False,
            "tables": [],
            "columns": [],
        }
        sources: list[tuple[Source, list[dict[str, Any] | None]]] = []
        calculated: dax.DaxNames | None = None
        calculated_refs: tuple[list[list[str]], list[str]] = ([], [])
        has_m = False
        for partition in table.partitions:
            if partition.kind == "m":
                has_m = True
                if partition.expression is None:
                    self._table_unknown(
                        out,
                        Unknown(
                            UnknownCategory.NOT_LITERAL,
                            "the partition has no source",
                            partition.file,
                            partition.line,
                        ),
                    )
                    continue
                sources.append(self._source(out, partition.expression, partition.file))
            elif partition.kind == "calculated" and partition.expression is not None:
                try:
                    calculated = dax.names(partition.expression.text)
                except dax.DaxError as error:
                    self._table_unknown(
                        out,
                        Unknown(
                            UnknownCategory.LIMIT if error.limit else UnknownCategory.NOT_LITERAL,
                            f"the calculated table's DAX cannot be read: {error.message}",
                            partition.file,
                            partition.expression.line,
                        ),
                    )
                    continue
                refs, tables, _, _ = self._resolve(calculated, table, keep_tables=True)
                if table.field_parameter:
                    # It reads what its fields read: the tables of the measures it names too
                    tables = sorted({*tables, *self._reached(refs)})
                calculated_refs = (refs, tables)
                out["tables"] = sorted({*tables, *(r[0] for r in refs)} - {table.name})
            elif partition.kind == "entity":
                name = partition.entity.get("expressionsource", "")
                self._table_unknown(
                    out, self.interpreter.entity(name, partition.file, partition.line)
                )
            elif partition.kind == "query":
                self._table_unknown(
                    out,
                    Unknown(
                        UnknownCategory.NOT_LITERAL,
                        "the partition is a SQL query on a data source of the model, which the "
                        "reader does not read",
                        partition.file,
                        partition.line,
                    ),
                )
            elif partition.kind not in ("calculationgroup", "policyrange", "calculated"):
                self._table_unknown(
                    out,
                    Unknown(
                        UnknownCategory.NOT_LITERAL,
                        f"the partition's source is of the type {partition.kind!r}, which the "
                        "reader does not read",
                        partition.file,
                        partition.line,
                    ),
                )
        if not has_m and table.refresh is not None:
            sources.append(self._source(out, table.refresh, table.file))
        out["not_dbt"] = bool(sources) and all(s.not_dbt for s, _ in sources)
        for item in table.fields:
            column = self._column(table, item, sources, calculated_refs)
            if column["file"] == table.file:
                del column["file"]  # a column is in its table's file, unless it says otherwise
            out["columns"].append(_compact(column))
        return _compact(out)

    # Partitions

    def _source(
        self, out: dict[str, Any], expression: Any, file: str
    ) -> tuple[Source, list[dict[str, Any] | None]]:
        """A partition's M, and for each of its reads what it is in the table's ``reads``: a
        navigation's one entry, or a native query's SQL, with its traced columns."""
        source = self.interpreter.partition(expression, file)
        for unknown in source.unknowns:
            self._table_unknown(out, unknown)
        sql: list[dict[str, Any] | None] = []
        for read in source.reads:
            if read.how == "navigation":
                out["reads"].append(_read_json(read, read.parts))
                sql.append(None)
            else:
                sql.append(self._sql(out, read))
        return source, sql

    def _sql(self, out: dict[str, Any], read: Read) -> dict[str, Any] | None:
        """The tables a native query reads, and each output column's table columns."""
        text = read.sql or ""
        if self.scan.parsed + len(text) > MAX_SQL_TOTAL:
            self._table_unknown(
                out,
                Unknown(
                    UnknownCategory.LIMIT,
                    f"the workspace has over {MAX_SQL_TOTAL // 2**20} MB of native SQL, and this "
                    "was not parsed",
                    read.file,
                    read.line,
                ),
            )
            return None
        self.scan.parsed += len(text)
        from sqlglot import exp
        from sqlglot import parse as parse_sql

        try:
            trees = [t for t in parse_sql(text, read=read.dialect) if t is not None]
        except Exception as error:  # sqlglot raises several types; hostile SQL recurses deeply
            self._table_unknown(
                out,
                Unknown(
                    UnknownCategory.SQL,
                    f"the native query cannot be parsed: {short_error(error)}",
                    read.file,
                    read.line,
                ),
            )
            return None
        if not trees or not all(isinstance(t, exp.Query) for t in trees):
            self._table_unknown(
                out,
                Unknown(
                    UnknownCategory.SQL, "the native query is not a query", read.file, read.line
                ),
            )
            return None
        for tree in trees:
            ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
            for found in tree.find_all(exp.Table):
                parts = [p.name for p in found.parts]
                if not parts or not parts[-1]:
                    continue  # a table function names no table
                if len(parts) == 1 and parts[0].lower() in ctes:
                    continue
                out["reads"].append(_read_json(read, self._qualified(parts, read)))
        traced = None
        if len(trees) == 1 and self.scan.traced + len(text) <= MAX_TRACED_TOTAL:
            self.scan.traced += len(text)
            traced = trace_columns(trees[0], read.dialect)
        if traced is None:
            return {"columns": None}
        columns: dict[str, Any] = {}
        star = traced.pop("*", None)
        for name, found_columns in traced.items():
            columns[name.lower()] = (
                [[self._qualified(p, read), c] for p, c in found_columns]
                if found_columns is not None
                else None
            )
        return {
            "columns": columns,
            "star": self._qualified(star, read) if star is not None else None,
        }

    def _qualified(self, parts: list[str | None], read: Read) -> list[str | None]:
        """A table's name in native SQL, with the database and schema its navigation names."""
        padded: list[str | None] = [None, None, *parts][-3:]
        if padded[0] is None and padded[1] is not None:
            padded[0] = read.database
        elif padded[0] is None and padded[1] is None and read.schema is not None:
            padded[0], padded[1] = read.database, read.schema
        return padded

    def _table_unknown(self, out: dict[str, Any], unknown: Unknown) -> None:
        record = _unknown_json(unknown)
        if record not in out["unknowns"]:
            out["unknowns"].append(record)

    # Columns and measures

    def _column(
        self,
        table: Table,
        item: Field,
        sources: list[tuple[Source, list[dict[str, Any] | None]]],
        calculated: tuple[list[list[str]], list[str]],
    ) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": item.name,
            "kind": item.kind,
            "type": item.type,
            "file": item.file,
            "line": item.line,
            "reads": [],
            "whole": False,
            "refs": [],
            "tables": [],
            "unknowns": [],
        }
        if item.kind == DATA:
            self._data(out, item, sources)
        elif item.kind == TABLE_COLUMN and (item.parameter or not table.field_parameter):
            # A field parameter's other columns hold its rows' names and order: they read nothing
            out["refs"], out["tables"] = calculated[0], calculated[1]
        elif item.kind in (CALCULATED, MEASURE) and item.expression is not None:
            try:
                found = dax.names(item.expression.text)
            except dax.DaxError as error:
                out["unknowns"].append(
                    {
                        "category": (
                            UnknownCategory.LIMIT if error.limit else UnknownCategory.NOT_LITERAL
                        ).value,
                        "reason": f"its DAX cannot be read: {error.message}",
                        "file": item.file,
                        "line": item.line,
                        "reference": item.name,
                        "partial": True,
                    }
                )
                return out
            refs, _, missing, alone = self._resolve(found, table, keep_tables=False)
            out["refs"] = [r for r in refs if r != [table.name, item.name]]
            if item.kind == MEASURE:  # not a calculated column, whose count the labels read as none
                out["tables"] = alone
            for reference, reason in missing:
                out["unknowns"].append(
                    {
                        "category": UnknownCategory.NOT_LITERAL.value,
                        "reason": reason,
                        "file": item.file,
                        "line": item.line,
                        "reference": reference,
                        "partial": True,
                    }
                )
        return out

    def _data(
        self,
        out: dict[str, Any],
        item: Field,
        sources: list[tuple[Source, list[dict[str, Any] | None]]],
    ) -> None:
        """A data column reads the source column its ``sourceColumn`` names, through each
        partition's steps."""
        name = item.source or item.name
        for source, sql in sources:
            if source.not_dbt or (not source.reads and not isinstance(source.rest, int)):
                continue  # nothing of dbt, or nothing known: the table's unknown says so
            found = source.lookup(name)
            if isinstance(found, Unknown):
                self._whole(out, name, found.reason, found.file, found.line)
                continue
            for index, origin in found:
                read = source.reads[index]
                if read.how == "navigation":
                    out["reads"].append(_column_read(list(read.parts), origin, read.heuristic))
                    continue
                traced = sql[index]
                if traced is None:
                    continue  # the SQL is not read: the table's unknown says so
                columns = traced["columns"]
                pairs = columns.get(origin.lower()) if columns is not None else None
                if columns is not None and origin.lower() not in columns and traced.get("star"):
                    pairs = [[traced["star"], origin]]
                if pairs is None:
                    self._whole(
                        out,
                        name,
                        f"the native query's column {origin!r} cannot be traced to its tables' "
                        f"columns, so {item.name} reads its tables whole",
                        read.file,
                        read.line,
                    )
                    continue
                for parts, column in pairs:
                    out["reads"].append(_column_read(parts, column, read.heuristic))

    def _whole(
        self, out: dict[str, Any], reference: str, reason: str, file: str, line: int
    ) -> None:
        out["whole"] = True
        out["unknowns"].append(
            {
                "category": UnknownCategory.NOT_LITERAL.value,
                "reason": reason,
                "file": file,
                "line": line,
                "reference": reference,
                "partial": False,
            }
        )

    def _resolve(
        self, found: dax.DaxNames, home: Table, keep_tables: bool
    ) -> tuple[list[list[str]], list[str], list[tuple[str, str]], list[str]]:
        """The model's columns and measures a DAX expression names, each ``[table, name]``; with
        ``keep_tables``, every table it names; what it names that the model does not have; and the
        tables it names alone and nothing of, as ``COUNTROWS(Orders)`` names ``Orders``. A
        measure reads such a table at node level, as the count of its rows does (LP-ngf); a table
        it also names a column or measure of, as ``SUMX(Orders, Orders[Amount])`` does, it reads
        through those."""
        refs: dict[tuple[str, str], list[str]] = {}
        tables: dict[str, str] = {}
        missing: list[tuple[str, str]] = []
        named = [t for t in found.tables if t.lower() in self.tables]
        named += [w for w in found.words if w.lower() in self.tables]
        by_name = {self.tables[n.lower()].name for n in named}
        for name in found.tables:
            if name.lower() not in self.tables:
                missing.append((f"'{name}'", f"the model has no table {name!r}"))
        for table_name, name, quoted in found.qualified:
            table = self.tables.get(table_name.lower())
            if table is None:
                if quoted:
                    missing.append(
                        (f"'{table_name}'[{name}]", f"the model has no table {table_name!r}")
                    )
                else:  # a variable's column, which names its table's column
                    self._bare(name, home, named, refs, missing)
                continue
            named.append(table.name)
            column = self.columns[table.name.lower()].get(name.lower())
            if column is not None:
                refs[(table.name, column.name)] = [table.name, column.name]
            elif name.lower() in self.measures:
                owner, measure = self.measures[name.lower()]
                refs[(owner.name, measure.name)] = [owner.name, measure.name]
            else:
                missing.append(
                    (
                        f"'{table.name}'[{name}]",
                        f"the table {table.name!r} has no column or measure {name!r}",
                    )
                )
        for name in found.bare:
            self._bare(name, home, named, refs, missing)
        for name in named:
            table = self.tables[name.lower()]
            tables[table.name.lower()] = table.name
        alone = sorted(by_name - {owner for owner, _ in refs})
        return (
            list(refs.values()),
            sorted(tables.values()) if keep_tables else [],
            missing,
            alone,
        )

    def _reached(self, refs: list[list[str]]) -> set[str]:
        """The tables some fields read (LP-wl7): a column's table, and what a measure's DAX
        reaches, through the measures it names, each read once."""
        out: set[str] = set()
        waiting = [(owner, name) for owner, name in refs]
        seen: set[str] = set()
        while waiting:
            owner, name = waiting.pop()
            if name.lower() in self.columns.get(owner.lower(), {}):
                out.add(self.tables[owner.lower()].name)
                continue
            found = self.measures.get(name.lower())
            if found is None or name.lower() in seen:
                continue
            seen.add(name.lower())
            home, measure = found
            if measure.expression is None:
                continue
            try:
                names = dax.names(measure.expression.text)
            except dax.DaxError:
                continue  # the measure's own unknown says so
            more, _, _, alone = self._resolve(names, home, keep_tables=False)
            out.update(alone)
            waiting += [(o, n) for o, n in more]
        return out

    def _bare(
        self,
        name: str,
        home: Table,
        named: list[str],
        refs: dict[tuple[str, str], list[str]],
        missing: list[tuple[str, str]],
    ) -> None:
        """``[name]``: a measure, a column of the table it is in, or of a table it names; else of
        the one table that has a column of that name."""
        key = name.lower()
        if key in self.measures:
            owner, measure = self.measures[key]
            refs[(owner.name, measure.name)] = [owner.name, measure.name]
            return
        candidates = [home.name, *named]
        found = [t for t in dict.fromkeys(candidates) if key in self.columns.get(t.lower(), {})]
        if not found:
            found = self.owners.get(key, [])
            if len(found) != 1:
                missing.append(
                    (
                        f"[{name}]",
                        f"no measure is named {name!r}, and "
                        + ("no table has a column" if not found else "several tables have columns")
                        + " of that name",
                    )
                )
                return
        for table_name in found:
            column = self.columns[table_name.lower()][key]
            refs[(self.tables[table_name.lower()].name, column.name)] = [
                self.tables[table_name.lower()].name,
                column.name,
            ]


def _read_json(read: Read, parts: Any) -> dict[str, Any]:
    out = {
        "parts": list(parts),
        "how": read.how,
        "connector": read.connector,
        "file": read.file,
        "line": read.line,
    }
    if read.heuristic:
        out["heuristic"] = True
    return out


def _column_read(parts: Any, column: str, heuristic: bool) -> dict[str, Any]:
    return (
        {"parts": parts, "column": column, "heuristic": True}
        if heuristic
        else {
            "parts": parts,
            "column": column,
        }
    )


def _compact(record: dict[str, Any]) -> dict[str, Any]:
    """A record without its empty lists, its false flags and its unknown types: a model's tables
    and columns are most of a scan, which the server reads at most 128 MB of."""
    return {k: v for k, v in record.items() if not (v is None or v is False or v == [])}


def _unknown_json(unknown: Unknown) -> dict[str, Any]:
    return {
        "category": unknown.category.value,
        "reason": unknown.reason,
        "file": unknown.file,
        "line": unknown.line,
    }


def _annotations(root: str, space: str) -> dict[str, Any]:
    """What the annotation file acknowledges, by file and line, and the consumers it declares with
    a Power BI ID, which are this reader's to link."""
    loader = DataFlowAnnotationLoader()
    file = load_annotations(loader, root, space)
    consumers = [c.to_json() for c in loader.get_consumers().values() if c.tool == POWERBI]
    return {"file": file, "acknowledged": loader.acknowledged, "consumers": consumers}
