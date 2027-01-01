"""A semantic model's tables, read from TMDL or from ``model.bim`` (task 9.6, D-j).

Both formats hold the same objects of the Tabular Object Model, so both are read into one shape:

- **tables**, each with its **columns**: a data column's ``sourceColumn``, the name of the column
  its partition's query gives; a calculated column's DAX; a calculated table's column; its
  **measures**, each with its DAX; and its **partitions**, each with its source: M (``m``), DAX
  (``calculated``), an entity of another model or of a lake (``entity``), or SQL (``query``). A
  table with incremental refresh has its policy's ``sourceExpression`` too, which is M;
- **shared expressions**: Power Query parameters and the queries tables are built on, in M.

Each table's **hierarchies** are read for the column each level is, as a report's visual can name a
level (task 9.7). Relationships, roles, perspectives, cultures and annotations say nothing of what
the model reads from dbt, so they are not read. A table declared in two TMDL files is one table, as
TMDL's partial declarations are. Names are compared without regard to case, as Power BI compares
them.

**model.bim** is JSON, read with the shared JSON loader after the file's cap. TMSL writes an
expression as one string or a list of lines. JSON keeps no lines, so each object's line is that of
its ``"name"`` in the file, found in order.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.parsers import safe_json
from lineagepilot_core.parsers.safe_json import ValueLines, error_line
from lineagepilot_core.readers.common.scan_file import objects
from lineagepilot_core.readers.powerbi.tmdl import Expression, TmdlObject

DATA, CALCULATED, TABLE_COLUMN, MEASURE = "column", "calculated", "calculated_table", "measure"


class ModelError(Exception):
    def __init__(self, message: str, file: str, line: int, limit: bool = False) -> None:
        super().__init__(message)
        self.message = message
        self.file = file
        self.line = line
        self.limit = limit


@dataclass
class Field:
    """A column or a measure."""

    name: str
    kind: str  # DATA, CALCULATED, TABLE_COLUMN or MEASURE
    file: str
    line: int
    source: str | None = None  # a data column's sourceColumn
    expression: Expression | None = None  # DAX
    type: str | None = None
    # A field parameter's fields column, which has the ParameterMetadata extended property: the
    # one column of the parameter that reads the fields its NAMEOF() calls name (LP-wl7)
    parameter: bool = False


@dataclass
class Partition:
    name: str
    kind: str  # m, calculated, entity, query, policyrange, calculationgroup, ...
    file: str
    line: int
    expression: Expression | None = None
    entity: dict[str, str] = field(default_factory=dict)


@dataclass
class Table:
    name: str
    file: str
    line: int
    fields: list[Field] = field(default_factory=list)
    partitions: list[Partition] = field(default_factory=list)
    refresh: Expression | None = None  # an incremental refresh policy's sourceExpression
    # Each hierarchy's levels, by name in lower case, to the column each level is (task 9.7)
    hierarchies: dict[str, dict[str, str]] = field(default_factory=dict)

    @property
    def calculated(self) -> bool:
        return any(p.kind == "calculated" for p in self.partitions)

    @property
    def field_parameter(self) -> bool:
        """A calculated table of rows like ``("Total", NAMEOF([Total]), 0)``, whose fields column
        says so: its other columns hold the rows' literal names and order."""
        return self.calculated and any(f.parameter for f in self.fields)


@dataclass
class Shared:
    """A shared expression: a parameter, or a query."""

    name: str
    file: str
    expression: Expression


@dataclass
class Model:
    name: str
    folder: str
    format: str
    file: str
    line: int = 1
    compatibility: int | None = None
    tables: list[Table] = field(default_factory=list)
    shared: dict[str, Shared] = field(default_factory=dict)  # by name in lower case


def from_tmdl(name: str, folder: str, files: list[tuple[str, TmdlObject]]) -> Model:
    """A model from its TMDL files, each ``(path, parsed)``: a file that could not be parsed is
    left out by the caller, and the rest are read."""
    model = Model(name, folder, "tmdl", files[0][0] if files else folder)
    tables: dict[str, Table] = {}
    for path, root in files:
        for item in root.children:
            if item.type == "model" and path.endswith("/model.tmdl"):
                model.file, model.line = path, item.line
            elif item.type == "database":
                level = item.property("compatibilityLevel")
                # isdigit() takes ² and other digits int() does not, and int() refuses one of
                # more than 4,300 digits (LP-257.3.2)
                if level is not None and level.isascii() and level.isdigit() and len(level) <= 9:
                    model.compatibility = int(level)
            elif item.type == "table" and item.name:
                table = tables.get(item.name.lower())
                if table is None:
                    table = tables[item.name.lower()] = Table(item.name, path, item.line)
                _tmdl_table(table, item, path)
            elif item.type == "expression" and item.name and item.default is not None:
                model.shared.setdefault(item.name.lower(), Shared(item.name, path, item.default))
    model.tables = list(tables.values())
    return model


def _tmdl_table(table: Table, item: TmdlObject, path: str) -> None:
    for child in item.children:
        if child.type in ("column", "measure") and child.name:
            if child.type == "measure":
                kind = MEASURE
            else:
                kind = CALCULATED if child.default is not None else DATA
            table.fields.append(
                Field(
                    child.name,
                    kind,
                    path,
                    child.line,
                    source=child.property("sourceColumn"),
                    expression=child.default,
                    type=child.property("dataType"),
                    parameter=child.type == "column"
                    and any(
                        p.type == "extendedproperty" and (p.name or "").lower() == _PARAMETER
                        for p in child.children
                    ),
                )
            )
        elif child.type == "partition" and child.name:
            kind = child.default.text.strip().lower() if child.default is not None else "m"
            partition = Partition(child.name, kind, path, child.line)
            partition.expression = child.expressions.get("source")
            for source in child.of_type("source"):
                # Its expressionSource names an expression, quoted as TMDL quotes names
                partition.entity = {k: _name(v) for k, (v, _) in source.properties.items()}
            table.partitions.append(partition)
        elif child.type == "refreshpolicy":
            table.refresh = child.expressions.get("sourceexpression")
        elif child.type == "hierarchy" and child.name:
            levels = table.hierarchies.setdefault(child.name.lower(), {})
            for level in child.of_type("level"):
                column = level.property("column")
                if level.name and column:
                    levels[level.name.lower()] = _name(column)
    _table_columns(table)


# The extended property that marks a field parameter's fields column, in lower case
_PARAMETER = "parametermetadata"


def _name(value: str) -> str:
    if len(value) >= 2 and value.startswith("'") and value.endswith("'"):
        return value[1:-1].replace("''", "'")
    return value


def _table_columns(table: Table) -> None:
    """A calculated table's data columns are the columns its DAX gives."""
    if table.calculated:
        for item in table.fields:
            if item.kind == DATA:
                item.kind = TABLE_COLUMN


# model.bim


def from_bim(name: str, folder: str, path: str, data: bytes) -> Model:
    """A model from its ``model.bim``. Raises ``ModelError``."""
    try:
        document = safe_json.loads(data)
    except ValueError as error:
        raise ModelError(
            f"the file is not JSON: {_short(error)}", path, error_line(error)
        ) from None
    if not isinstance(document, dict) or not isinstance(document.get("model"), dict):
        raise ModelError("the file is not a TMSL database: it has no model", path, 1)
    text = data.decode("utf-8", "replace")
    lines = ValueLines(text)
    model = Model(name, folder, "tmsl", path)
    level = document.get("compatibilityLevel")
    if isinstance(level, int) and not isinstance(level, bool):
        model.compatibility = level
    body = document["model"]
    for raw in objects(body.get("tables")):
        table_name = raw.get("name")
        if not isinstance(table_name, str) or not table_name:
            continue
        table = Table(table_name, path, lines.find(table_name, 0))
        start = table.line
        for column in objects(raw.get("columns")):
            column_name = column.get("name")
            if not isinstance(column_name, str) or not column_name:
                continue
            kind = column.get("type", "data")
            if kind == "rowNumber":
                continue
            line = lines.find(column_name, start + 1)
            expression = _bim_expression(column.get("expression"), line)
            table.fields.append(
                Field(
                    column_name,
                    CALCULATED if kind == "calculated" else DATA,
                    path,
                    line,
                    source=_string(column.get("sourceColumn")),
                    expression=expression if kind == "calculated" else None,
                    type=_string(column.get("dataType")),
                    parameter=any(
                        isinstance(p.get("name"), str) and p["name"].lower() == _PARAMETER
                        for p in objects(column.get("extendedProperties"))
                    ),
                )
            )
        for measure in objects(raw.get("measures")):
            measure_name = measure.get("name")
            if not isinstance(measure_name, str) or not measure_name:
                continue
            line = lines.find(measure_name, start + 1)
            table.fields.append(
                Field(
                    measure_name,
                    MEASURE,
                    path,
                    line,
                    expression=_bim_expression(measure.get("expression"), line),
                )
            )
        for partition in objects(raw.get("partitions")):
            partition_name = partition.get("name")
            source = partition.get("source")
            if not isinstance(partition_name, str) or not isinstance(source, dict):
                continue
            line = lines.find(partition_name, start + 1)
            kind = str(source.get("type", "m")).lower()
            text_of = source.get("query") if kind == "query" else source.get("expression")
            table.partitions.append(
                Partition(
                    partition_name,
                    kind,
                    path,
                    line,
                    expression=_bim_expression(text_of, line),
                    entity={
                        k.lower(): v
                        for k in ("entityName", "expressionSource", "schemaName")
                        if isinstance(v := source.get(k), str)
                    },
                )
            )
        for hierarchy in objects(raw.get("hierarchies")):
            if isinstance(hierarchy.get("name"), str) and hierarchy["name"]:
                levels = table.hierarchies.setdefault(hierarchy["name"].lower(), {})
                for level in objects(hierarchy.get("levels")):
                    if isinstance(level.get("name"), str) and isinstance(level.get("column"), str):
                        levels[level["name"].lower()] = level["column"]
        policy = raw.get("refreshPolicy")
        if isinstance(policy, dict):
            table.refresh = _bim_expression(policy.get("sourceExpression"), start)
        _table_columns(table)
        model.tables.append(table)
    for raw in objects(body.get("expressions")):
        expression_name = raw.get("name")
        if not isinstance(expression_name, str) or not expression_name:
            continue
        line = lines.find(expression_name, 0)
        expression = _bim_expression(raw.get("expression"), line)
        if expression is not None:
            model.shared.setdefault(
                expression_name.lower(), Shared(expression_name, path, expression)
            )
    return model


def _bim_expression(value: Any, line: int) -> Expression | None:
    if isinstance(value, str):
        return Expression(value, line)
    if isinstance(value, list) and all(isinstance(v, str) for v in value):
        return Expression("\n".join(value), line)
    return None


def _string(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def _short(error: Exception) -> str:
    text = str(error).splitlines()[0] if str(error) else type(error).__name__
    return text if len(text) <= 200 else text[:199] + "…"
