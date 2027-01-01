"""What a partition's Power Query M reads, followed step by step and never evaluated (task 9.6).

A partition's M is a ``let`` whose steps build on each other by name. The reader follows them
from the connector to the table, as Desktop writes them:

- **The four connectors**: ``Snowflake.Databases``, ``Databricks.Catalogs``,
  ``GoogleBigQuery.Database`` and ``Sql.Database``; with ``Sql.Databases``, the same SQL Server
  connector with no database named, and ``DatabricksMultiCloud.Catalogs``, Databricks' connector
  outside Azure. Each lists databases, which navigation steps pick by name:
  ``Source{[Name="SHOP_DB",Kind="Database"]}[Data]``, then a schema and a table; SQL Server's own
  form is ``Source{[Schema="dbo",Item="Orders"]}[Data]``. A Databricks catalog is
  ``Kind="Database"``. ``Sql.Database``'s database, and a Databricks ``Catalog`` option before a
  schema, are the first part of the name;
- **Native SQL**: ``Value.NativeQuery(<a database>, "<SQL>")``, and ``Sql.Database``'s ``Query``
  option. The SQL is parsed later, in the connector's dialect (``readers.powerbi.scan``);
- **Columns**: after the table, steps that only select, remove, rename or retype columns, with
  literal lists, keep each column's source. So does ``Table.TransformColumnNames`` with
  ``Text.Lower``, ``Text.Upper`` or ``Text.Proper``, as columns are matched in any case (LP-1mi).
  So do steps that change only rows or values: ``Table.SelectRows``, ``Table.Sort``,
  ``Table.Distinct``, ``Table.TransformColumns``, ``Table.ReplaceValue`` and the like.
  ``Table.AddColumn`` adds a column that reads the columns its ``each`` names, as ``[Amount]``,
  when the ``each`` is made of them, values, operators, ``if``, ``try`` and the library's
  functions of values (``Text.``, ``Number.``, ``Date.`` and the like) (LP-8xgs). The source of a
  column added otherwise is not known, as one that names the row whole (``_``), another step, or
  a function of the model's own M; and so is one ``Table.AddIndexColumn`` adds.
  ``Table.Group`` keeps its keys; ``Table.NestedJoin`` keeps its first table's columns, and
  ``Table.ExpandTableColumn`` then gives the second table's, none of dbt's when that table is
  data written in the query. A join whose first table is no dbt table's, such as a file's, reads
  what its second table reads, and the first table's columns read no dbt column (LP-9r9), but for
  its keys in an ``Inner`` or ``RightOuter`` join: each value they keep is one of the second
  table's keys, so each key reads the second table's. Any other step makes the columns it may
  change unknown, and the columns of a table that reads them read its tables whole;
- **Parameters** (D-l): a shared expression with ``meta [IsParameterQuery=true]`` and a literal
  text value is filled in, and a name it gives is ``heuristic``, as a deployment can set another
  value. A shared expression that is a query is followed as a step is, and so is another table's
  query, named by its partition;
- **Not a dbt source**: M that reads a file, a web page, SharePoint, or data written in the query
  (``#table``, ``Table.FromRows``) reads nothing from dbt.

What cannot be followed is an ``Unknown``, at the line of the step that causes it:
``service_object`` for a dataflow or another model (``PowerPlatform.Dataflows``,
``PowerBI.Dataflows``, ``AnalysisServices.Database``), and ``not_literal`` for anything else: a
connector other than the four, which the reason names; a name built from a function or joined from
text at run time; a parameter with no literal value; a function of the model's own M; a step chosen
by ``if`` or ``try``.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.powerbi.m import (
    Binary,
    Call,
    FieldOf,
    Ident,
    Item,
    Let,
    ListOf,
    Literal,
    MError,
    Meta,
    Node,
    Other,
    Record,
    Text,
    parse,
)
from lineagepilot_core.readers.powerbi.model import Model, Partition
from lineagepilot_core.readers.powerbi.tmdl import Expression

# M parsed in one read, in characters
MAX_TOTAL = 32 * 1024 * 1024
# Steps, queries and expressions followed inside each other
MAX_NESTING = 120
# A text the M builds with &: each step can double one (LP-257.3.2)
MAX_TEXT = 1_000_000

# The connectors read, with their SQL dialect for sqlglot (the mapping note, design section 7.1)
CONNECTORS = {
    "Snowflake.Databases": "snowflake",
    "Databricks.Catalogs": "databricks",
    "DatabricksMultiCloud.Catalogs": "databricks",
    "GoogleBigQuery.Database": "bigquery",
    "Sql.Database": "tsql",
    "Sql.Databases": "tsql",
}
READ = "Snowflake.Databases, Databricks.Catalogs, GoogleBigQuery.Database and Sql.Database"
# What reads an object defined in the Power BI service, not in the workspace
SERVICE = frozenset(
    {
        "PowerPlatform.Dataflows",
        "PowerBI.Dataflows",
        "PowerBI.Datamarts",
        "AnalysisServices.Database",
        "AnalysisServices.Databases",
    }
)
# Libraries whose functions read files, the web or data written in the query, never a warehouse
_NOT_DBT_LIBRARIES = frozenset(
    {
        "AzureStorage",
        "Binary",
        "Csv",
        "Excel",
        "File",
        "Folder",
        "Html",
        "Json",
        "Lines",
        "List",
        "OData",
        "Parquet",
        "Pdf",
        "SharePoint",
        "Web",
        "Xml",
    }
)
_NOT_DBT_TABLES = frozenset(
    {
        "#table",
        "Table.FromColumns",
        "Table.FromList",
        "Table.FromRecords",
        "Table.FromRows",
        "Table.FromValue",
        "Record.ToTable",
    }
)
# Database connectors that are not the four: named in their unknown's reason
_OTHER_DATABASES = frozenset(
    {
        "AmazonRedshift.Database",
        "AzureDataExplorer.Contents",
        "CommonDataService.Database",
        "Databricks.Query",
        "Db2.Database",
        "Exasol.Database",
        "Fabric.Warehouse",
        "Impala.Database",
        "Lakehouse.Contents",
        "MySQL.Database",
        "Odbc.DataSource",
        "Odbc.Query",
        "OleDb.DataSource",
        "OleDb.Query",
        "Oracle.Database",
        "PostgreSQL.Database",
        "SapHana.Database",
        "Spark.Tables",
        "Sybase.Database",
        "Teradata.Database",
        "Vertica.Database",
    }
)
# Steps that change only rows or values, or drop or reorder columns: each column keeps its source
_KEEP = frozenset(
    {
        "Table.AddKey",
        "Table.AlternateRows",
        "Table.Buffer",
        "Table.Distinct",
        "Table.FillDown",
        "Table.FillUp",
        "Table.FirstN",
        "Table.LastN",
        "Table.MaxN",
        "Table.MinN",
        "Table.Range",
        "Table.RemoveColumns",
        "Table.RemoveFirstN",
        "Table.RemoveLastN",
        "Table.RemoveMatchingRows",
        "Table.RemoveRowsWithErrors",
        "Table.ReorderColumns",
        "Table.Repeat",
        "Table.ReplaceErrorValues",
        "Table.ReplaceKeys",
        "Table.ReplaceValue",
        "Table.ReverseRows",
        "Table.SelectColumns",
        "Table.SelectRows",
        "Table.SelectRowsWithErrors",
        "Table.Skip",
        "Table.Sort",
        "Table.StopFolding",
        "Table.TransformColumnTypes",
        "Table.TransformColumns",
    }
)
_ADD = frozenset({"Table.AddColumn", "Table.AddIndexColumn"})
_JOIN = frozenset({"Table.NestedJoin", "Table.AddJoinColumn"})
_EXPAND = frozenset({"Table.ExpandTableColumn", "Table.ExpandRecordColumn"})
_COMBINE = frozenset({"Table.Join", "Table.FuzzyJoin", "Table.FuzzyNestedJoin"})
# JoinKind's values, by their number, and the kinds that keep only rows whose first table's keys
# are the second's
_JOIN_KINDS = {"0": "Inner", "1": "LeftOuter", "2": "RightOuter", "3": "FullOuter"}
_KEYS_FROM_THE_SECOND = frozenset({"Inner", "RightOuter"})
# What Table.TransformColumnNames may apply and keep each column's source: these change only a
# name's case, and columns are matched in any case
_CASE_ONLY = frozenset({"Text.Lower", "Text.Upper", "Text.Proper"})
# The library's namespaces of functions, and of values, that take and give values, never a table
# or a source: an each made of them and the row's fields reads only those fields (LP-8xgs)
_OF_VALUES = frozenset(
    {
        "Byte",
        "Character",
        "Combiner",
        "Comparer",
        "Culture",
        "Currency",
        "Date",
        "DateTime",
        "DateTimeZone",
        "Day",
        "Decimal",
        "Double",
        "Duration",
        "Int16",
        "Int32",
        "Int64",
        "Int8",
        "List",
        "Logical",
        "Number",
        "Occurrence",
        "Order",
        "Percentage",
        "QuoteStyle",
        "Replacer",
        "RoundingMode",
        "Single",
        "Splitter",
        "Text",
        "Time",
    }
)
# What else an each may hold and still read only the row's fields it names
_OF_VALUES_KINDS = frozenset({"if", "try", "error", "unary", "type", "range"})


@dataclass(frozen=True, slots=True)
class Unknown:
    """What cannot be followed, at the line that causes it."""

    category: UnknownCategory
    reason: str
    file: str
    line: int


@dataclass(frozen=True, slots=True)
class Read:
    """A table a partition reads: by navigation, ``parts`` as ``[database, schema, table]``; or
    by native SQL, in ``dialect``, on ``database`` and ``schema`` where navigation names them."""

    how: str  # navigation, or sql
    connector: str
    heuristic: bool
    file: str
    line: int
    parts: tuple[str | None, ...] = ()
    sql: str | None = None
    dialect: str | None = None
    database: str | None = None
    schema: str | None = None


# A column's source: (the index of a read, the column's name there), each; or why it is not known
ColumnSource = tuple[tuple[int, str], ...] | Unknown


@dataclass
class Source:
    """What one partition reads: its tables, and where each of its columns comes from. A name
    not in ``columns`` comes from ``rest``: a read, whose column of the same name it is, or not
    known."""

    reads: list[Read] = field(default_factory=list)
    columns: dict[str, ColumnSource] = field(default_factory=dict)
    rest: int | Unknown | None = 0  # None: the rest are no dbt table's columns
    unknowns: list[Unknown] = field(default_factory=list)
    not_dbt: bool = False
    nested: dict[str, Source] = field(default_factory=dict)

    def lookup(self, name: str) -> ColumnSource:
        found = self.columns.get(name.lower())
        if found is not None:
            return found
        if self.rest is None:
            return ()
        return ((self.rest, name),) if isinstance(self.rest, int) else self.rest

    def unknown_columns(self, why: Unknown) -> Source:
        return Source(list(self.reads), {}, why, list(self.unknowns))


@dataclass(frozen=True, slots=True)
class _Text:
    value: str
    heuristic: bool


@dataclass(frozen=True, slots=True)
class _Databases:
    """A connector's list of databases, or the tables under a navigation step."""

    connector: str
    database: str | None  # a first part every name under it has, where the connector gives one
    always: bool  # whether the database is the first part even before a navigation by Name
    heuristic: bool
    parts: tuple[str, ...] = ()
    kinds: tuple[str | None, ...] = ()
    row: bool = False  # picked by {[...]} and not yet [Data]
    line: int = 0  # the line, in the file, of the navigation step that picked the last part
    file: str = ""


@dataclass(frozen=True, slots=True)
class _NotDbt:
    function: str


@dataclass(frozen=True, slots=True)
class _Function:
    name: str


class _Opaque:
    """A value the reader does not follow: a number, a record, a row."""


_OPAQUE = _Opaque()
_Value = _Text | _Databases | Source | _NotDbt | _Function | Unknown | _Opaque


@dataclass
class _Scope:
    steps: dict[str, Node]
    parent: _Scope | None
    file: str
    base: int  # the line, in the file, of the M's first line
    memo: dict[str, _Value] = field(default_factory=dict)
    active: set[str] = field(default_factory=set)


class Interpreter:
    """Follows the M of one model's partitions, with its shared expressions and its queries."""

    def __init__(self, model: Model) -> None:
        self.shared = {s.name: s for s in model.shared.values()}
        self.queries: dict[str, tuple[Partition, Expression]] = {}
        for table in model.tables:
            for partition in table.partitions:
                if partition.kind == "m" and partition.expression is not None:
                    self.queries.setdefault(partition.name, (partition, partition.expression))
        self.parsed: dict[tuple[str, int, str], Node | Unknown] = {}
        self.values: dict[str, _Value] = {}
        self.active: set[str] = set()
        self.total = 0
        self.nesting = 0

    def partition(self, expression: Expression, file: str) -> Source:
        """What a partition's M, or an incremental refresh policy's, reads."""
        tree = self._parse(expression, file)
        if isinstance(tree, Unknown):
            return Source(unknowns=[tree], rest=tree)
        scope = _Scope({}, None, file, expression.line)
        try:
            return self._source(self._value(tree, scope), scope, 1)
        except RecursionError:  # pragma: no cover - the caps keep nesting under the limit
            self.nesting = 0
            deep = Unknown(
                UnknownCategory.LIMIT, "the M nests too deeply to follow", file, expression.line
            )
            return Source(unknowns=[deep], rest=deep)

    def entity(self, name: str, file: str, line: int) -> Unknown:
        """Why a partition on an entity of a shared expression, as Direct Lake and DirectQuery to
        another model write it, is not read."""
        if name in self.shared:
            try:
                value = self._shared(name)
            except RecursionError:  # pragma: no cover - as in partition
                self.nesting = 0
                value = _OPAQUE
            if isinstance(value, Unknown) and value.category is UnknownCategory.SERVICE_OBJECT:
                return value
        return Unknown(
            UnknownCategory.NOT_LITERAL,
            f"the partition reads an entity through the expression {name!r}, as Direct Lake and "
            "DirectQuery to another model do, which the reader does not follow",
            file,
            line,
        )

    # Parsing

    def _parse(self, expression: Expression, file: str) -> Node | Unknown:
        # By text too: two expressions of model.bim can be given the same line
        key = (file, expression.line, expression.text)
        if key in self.parsed:
            return self.parsed[key]
        if self.total + len(expression.text) > MAX_TOTAL:
            found: Node | Unknown = Unknown(
                UnknownCategory.LIMIT,
                f"the model has over {MAX_TOTAL // 2**20} MB of M, and this was not read",
                file,
                expression.line,
            )
        else:
            self.total += len(expression.text)
            try:
                found = parse(expression.text)
            except MError as error:
                found = Unknown(
                    UnknownCategory.LIMIT if error.limit else UnknownCategory.NOT_LITERAL,
                    f"the M cannot be read: {error.message}",
                    file,
                    expression.line + error.line - 1,
                )
        self.parsed[key] = found
        return found

    # Values

    def _value(self, node: Node, scope: _Scope) -> _Value:
        self.nesting += 1
        try:
            if self.nesting > MAX_NESTING:
                return self._unknown(
                    UnknownCategory.LIMIT,
                    f"the query builds on itself more than {MAX_NESTING} steps deep",
                    scope,
                    node,
                )
            return self._evaluate(node, scope)
        finally:
            self.nesting -= 1

    def _evaluate(self, node: Node, scope: _Scope) -> _Value:
        if isinstance(node, Ident):
            return self._name(node, scope)
        if isinstance(node, Text):
            return _Text(node.value, False)
        if isinstance(node, Call):
            return self._call(node, scope)
        if isinstance(node, Item):
            return self._item(node, scope)
        if isinstance(node, FieldOf):
            target = self._value(node.target, scope)
            if isinstance(target, _Databases) and target.row and node.name == "Data":
                return replace(target, row=False)
            return target if isinstance(target, (Unknown, _NotDbt)) else _OPAQUE
        if isinstance(node, Let):
            inner = _Scope(
                {name: value for name, value, _ in node.steps}, scope, scope.file, scope.base
            )
            for name, _, _ in node.steps:
                self._step(inner, name)  # in order, so a step's steps are known before it
            return self._value(node.body, inner)
        if isinstance(node, Meta):
            return self._value(node.value, scope)
        if isinstance(node, Binary) and node.op == "&":
            left, right = self._value(node.left, scope), self._value(node.right, scope)
            if isinstance(left, _Text) and isinstance(right, _Text):
                if len(left.value) + len(right.value) > MAX_TEXT:
                    return self._unknown(
                        UnknownCategory.LIMIT,
                        f"a text the M builds with & is over {MAX_TEXT:,} characters",
                        scope,
                        node,
                    )
                return _Text(left.value + right.value, left.heuristic or right.heuristic)
            if isinstance(left, Unknown):
                return left
            if isinstance(right, Unknown):
                return right
            if self._tabular(left) or self._tabular(right):
                return self._combine([left, right], scope, node, "&")
            return _OPAQUE
        if isinstance(node, Other) and node.kind in ("if", "try"):
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                f"the value is chosen by {node.kind} when the query runs",
                scope,
                node,
            )
        if isinstance(node, Other) and node.kind == "function":
            return _Function("")
        return _OPAQUE

    def _name(self, node: Ident, scope: _Scope) -> _Value:
        current: _Scope | None = scope
        while current is not None:
            if node.name in current.steps:
                return self._step(current, node.name)
            current = current.parent
        if node.name in self.shared:
            return self._shared(node.name)
        if node.name in self.queries:
            return self._query(node.name)
        return self._unknown(
            UnknownCategory.NOT_LITERAL,
            f"{node.name} is not a step, a parameter or a query of the model",
            scope,
            node,
        )

    def _step(self, scope: _Scope, name: str) -> _Value:
        if name in scope.memo:
            return scope.memo[name]
        if name in scope.active:
            return Unknown(
                UnknownCategory.NOT_LITERAL,
                f"the step {name} refers to itself",
                scope.file,
                scope.base,
            )
        scope.active.add(name)
        try:
            value = self._value(scope.steps[name], scope)
        finally:
            scope.active.discard(name)
        scope.memo[name] = value
        return value

    def _shared(self, name: str) -> _Value:
        """A shared expression: a parameter's value, or a query's."""
        key = f"shared\0{name}"
        if key in self.values:
            return self.values[key]
        shared = self.shared[name]
        if key in self.active:
            return Unknown(
                UnknownCategory.NOT_LITERAL,
                f"the expression {name} refers to itself",
                shared.file,
                shared.expression.line,
            )
        tree = self._parse(shared.expression, shared.file)
        if isinstance(tree, Unknown):
            self.values[key] = tree
            return tree
        self.active.add(key)
        try:
            scope = _Scope({}, None, shared.file, shared.expression.line)
            if isinstance(tree, Meta) and _is_parameter(tree.meta):
                inner = self._value(tree.value, scope)
                value: _Value = (
                    _Text(inner.value, True)
                    if isinstance(inner, _Text)
                    else Unknown(
                        UnknownCategory.NOT_LITERAL,
                        f"the parameter {name} has no literal text value",
                        shared.file,
                        shared.expression.line,
                    )
                )
            elif isinstance(tree, Other) and tree.kind == "function":
                value = _Function(name)
            else:
                value = self._value(tree, scope)
        finally:
            self.active.discard(key)
        self.values[key] = value
        return value

    def _query(self, name: str) -> _Value:
        """Another table's query, named by its partition."""
        key = f"query\0{name}"
        if key in self.values:
            return self.values[key]
        partition, expression = self.queries[name]
        if key in self.active:
            return Unknown(
                UnknownCategory.NOT_LITERAL,
                f"the query {name} refers to itself",
                partition.file,
                expression.line,
            )
        tree = self._parse(expression, partition.file)
        if isinstance(tree, Unknown):
            self.values[key] = tree
            return tree
        self.active.add(key)
        try:
            value = self._value(tree, _Scope({}, None, partition.file, expression.line))
        finally:
            self.active.discard(key)
        self.values[key] = value
        return value

    # Calls

    def _call(self, node: Call, scope: _Scope) -> _Value:
        function = node.function
        if not isinstance(function, Ident):
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                "the step calls a function the reader cannot name",
                scope,
                node,
            )
        name = function.name
        if self._defined(name, scope):
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                f"the step calls {name}, a function of the model's own M, which the reader does "
                "not follow",
                scope,
                node,
            )
        if name in CONNECTORS:
            return self._connector(name, node, scope)
        if name == "Value.NativeQuery":
            return self._native(node, scope)
        if name in SERVICE:
            what = "a dataflow" if "Dataflow" in name else "another model"
            return self._unknown(
                UnknownCategory.SERVICE_OBJECT,
                f"it reads {what} in the Power BI service, through {name}",
                scope,
                node,
            )
        if name in _NOT_DBT_TABLES or name.split(".", 1)[0] in _NOT_DBT_LIBRARIES:
            return _NotDbt(name)
        if name.startswith("Table."):
            return self._table_step(name, node, scope)
        if name in _OTHER_DATABASES:
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                f"it reads through {name}, a connector the reader does not read; it reads {READ}",
                scope,
                node,
            )
        return self._unknown(
            UnknownCategory.NOT_LITERAL,
            f"the step calls {name}, which the reader does not follow",
            scope,
            node,
        )

    def _defined(self, name: str, scope: _Scope) -> bool:
        current: _Scope | None = scope
        while current is not None:
            if name in current.steps:
                return True
            current = current.parent
        return name in self.shared or name in self.queries

    def _connector(self, name: str, node: Call, scope: _Scope) -> _Value:
        database: str | None = None
        heuristic = False
        args = node.args
        if name == "Sql.Database":
            if len(args) < 2:
                return self._unknown(
                    UnknownCategory.NOT_LITERAL, "Sql.Database names no database", scope, node
                )
            named = self._text(args[1], scope, "the database")
            if isinstance(named, Unknown):
                return named
            database, heuristic = named.value, named.heuristic
            options = args[2] if len(args) > 2 else None
            query = options.get("Query") if isinstance(options, Record) else None
            if query is not None:
                sql = self._text(query, scope, "the query")
                if isinstance(sql, Unknown):
                    return sql
                return self._sql_source(name, sql, database, None, heuristic, scope, node)
        elif name.startswith(("Databricks", "DatabricksMultiCloud")):
            options = args[2] if len(args) > 2 else None
            catalog = options.get("Catalog") if isinstance(options, Record) else None
            if isinstance(catalog, Text) and catalog.value:
                database = catalog.value
        return _Databases(name, database, name == "Sql.Database", heuristic)

    def _native(self, node: Call, scope: _Scope) -> _Value:
        if len(node.args) < 2:
            return self._unknown(
                UnknownCategory.NOT_LITERAL, "Value.NativeQuery has no query", scope, node
            )
        target = self._value(node.args[0], scope)
        if isinstance(target, (Unknown, _NotDbt)):
            return target
        if not isinstance(target, _Databases) or target.row:
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                "Value.NativeQuery runs on something the reader cannot follow",
                scope,
                node,
            )
        sql = self._text(node.args[1], scope, "the query")
        if isinstance(sql, Unknown):
            return sql
        database = target.parts[0] if target.parts else target.database
        schema = target.parts[1] if len(target.parts) > 1 else None
        return self._sql_source(
            target.connector, sql, database, schema, target.heuristic, scope, node
        )

    def _sql_source(
        self,
        connector: str,
        sql: _Text,
        database: str | None,
        schema: str | None,
        heuristic: bool,
        scope: _Scope,
        node: Node,
    ) -> Source:
        read = Read(
            "sql",
            connector,
            heuristic or sql.heuristic,
            scope.file,
            self._line(scope, node),
            sql=sql.value,
            dialect=CONNECTORS[connector],
            database=database,
            schema=schema,
        )
        return Source([read])

    def _item(self, node: Item, scope: _Scope) -> _Value:
        target = self._value(node.target, scope)
        if isinstance(target, (Unknown, _NotDbt)):
            return target
        if not isinstance(target, _Databases) or target.row:
            return _OPAQUE  # a row of a table, or an item of a list
        selector = node.selector
        if not isinstance(selector, Record):
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                "the navigation picks a row by its position, not by its name",
                scope,
                node,
            )
        fields = dict(selector.fields)
        kind = fields.get("Kind")
        kind_text = kind.value if isinstance(kind, Text) else None
        if "Schema" in fields and "Item" in fields:
            steps = [(fields["Schema"], "Schema"), (fields["Item"], kind_text or "Table")]
        elif "Name" in fields:
            steps = [(fields["Name"], kind_text)]
        elif "Item" in fields:
            steps = [(fields["Item"], kind_text)]
        else:
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                f"the navigation selects by {', '.join(fields) or 'nothing'}, which the reader "
                "does not follow",
                scope,
                node,
            )
        parts, kinds = list(target.parts), list(target.kinds)
        heuristic = target.heuristic
        if not parts and target.database is not None and (target.always or steps[0][1] == "Schema"):
            parts.append(target.database)
            kinds.append("Database")
        for value, step_kind in steps:
            named = self._text(value, scope, "a name the navigation picks")
            if isinstance(named, Unknown):
                return named
            parts.append(named.value)
            kinds.append(step_kind)
            heuristic = heuristic or named.heuristic
        return replace(
            target,
            parts=tuple(parts),
            kinds=tuple(kinds),
            heuristic=heuristic,
            row=True,
            line=self._line(scope, node),
            file=scope.file,
        )

    def _text(self, node: Node, scope: _Scope, what: str) -> _Text | Unknown:
        value = self._value(node, scope)
        if isinstance(value, (_Text, Unknown)):
            return value
        return self._unknown(
            UnknownCategory.NOT_LITERAL,
            f"{what} is not literal text: it is built when the query runs",
            scope,
            node,
        )

    # Tables

    def _tabular(self, value: _Value) -> bool:
        return isinstance(value, (Source, _NotDbt)) or (
            isinstance(value, _Databases) and not value.row
        )

    def _table(self, value: _Value, scope: _Scope, node: Node) -> Source | _NotDbt | Unknown:
        """A value used as a table."""
        if isinstance(value, (Source, _NotDbt, Unknown)):
            return value
        if isinstance(value, _Databases) and not value.row and value.parts:
            if (value.kinds and value.kinds[-1] in ("Table", "View")) or len(value.parts) >= 3:
                padded: list[str | None] = [None, None, *value.parts]
                read = Read(
                    "navigation",
                    value.connector,
                    value.heuristic,
                    value.file or scope.file,
                    value.line or self._line(scope, node),
                    parts=tuple(padded[-3:]),
                )
                return Source([read])
            where = (value.kinds[-1] or "level").lower()
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                f"the navigation stops at the {where} {value.parts[-1]!r}, before a table",
                scope,
                node,
            )
        if isinstance(value, _Databases) and value.row:
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                "the navigation picks a row and does not take its [Data]",
                scope,
                node,
            )
        if isinstance(value, _Databases):
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                f"{value.connector} is called, and the query names no table of it",
                scope,
                node,
            )
        if isinstance(value, _Function):
            return self._unknown(
                UnknownCategory.NOT_LITERAL,
                "the query is a function of the model's own M, which the reader does not follow",
                scope,
                node,
            )
        return self._unknown(
            UnknownCategory.NOT_LITERAL,
            "the query's value is not a table the reader can follow",
            scope,
            node,
        )

    def _table_step(self, name: str, node: Call, scope: _Scope) -> _Value:
        args = node.args
        if not args:
            return self._unknown(UnknownCategory.NOT_LITERAL, f"{name} has no table", scope, node)
        if name == "Table.Combine":
            items = args[0].items if isinstance(args[0], ListOf) else [args[0]]
            return self._combine([self._value(i, scope) for i in items], scope, node, name)
        first = self._table(self._value(args[0], scope), scope, args[0])
        other: Source | _NotDbt | Unknown | None = None
        own_data = False
        if isinstance(first, _NotDbt) and (name in _JOIN or name in _COMBINE) and len(args) > 2:
            other = self._table(self._value(args[2], scope), scope, args[2])
            if isinstance(other, Unknown) or (
                isinstance(other, Source) and (other.reads or other.unknowns)
            ):
                # A file's data, say, joined to a table that may be dbt's (LP-9r9): what the
                # join reads, the table reads, and none of the first table's columns is dbt's
                first, own_data = Source(rest=None), True
        if not isinstance(first, Source):
            return first
        line = self._line(scope, node)
        why = Unknown(
            UnknownCategory.NOT_LITERAL,
            f"the column comes from {name}, at line {line}, which the reader does not follow "
            "column by column",
            scope.file,
            line,
        )
        if name in _KEEP:
            return first
        if name == "Table.TransformColumnNames":
            return first if len(args) > 1 and _case_only(args[1]) else first.unknown_columns(why)
        if name == "Table.RenameColumns":
            pairs = self._pairs(args[1], scope) if len(args) > 1 else None
            if pairs is None:
                return first.unknown_columns(why)
            columns = dict(first.columns)
            renamed = [(new, first.lookup(old)) for old, new in pairs]
            for old, _ in pairs:
                columns.pop(old.lower(), None)
            for new, source in renamed:
                columns[new.lower()] = source
            return replace(first, columns=columns, nested=dict(first.nested))
        if name in _ADD or name == "Table.DuplicateColumn":
            position = 2 if name == "Table.DuplicateColumn" else 1
            added = self._literal(args[position], scope) if len(args) > position else None
            if added is None:
                return first.unknown_columns(why)
            columns = dict(first.columns)
            if name == "Table.DuplicateColumn":
                copied = self._literal(args[1], scope)
                columns[added.lower()] = first.lookup(copied) if copied is not None else why
            elif name == "Table.AddColumn" and len(args) > 2:
                columns[added.lower()] = self._added(args[2], first, scope, why)
            else:
                columns[added.lower()] = why
            return replace(first, columns=columns, nested=dict(first.nested))
        if name in _JOIN:
            if other is None:
                other = (
                    self._table(self._value(args[2], scope), scope, args[2])
                    if len(args) > 2
                    else why
                )
            added = self._literal(args[4], scope) if len(args) > 4 else None
            joined = self._joined(first, other)
            if added is None:
                return joined.unknown_columns(why)
            if own_data and isinstance(other, Source) and len(args) > 5:
                self._keys_from(joined, other, len(first.reads), args, scope)
            joined.columns[added.lower()] = why
            if isinstance(other, Source):
                joined.nested[added.lower()] = _shifted(other, len(first.reads))
            elif isinstance(other, _NotDbt):  # data written in the query, as #table (LP-1mi)
                joined.nested[added.lower()] = Source(not_dbt=True)
            return joined
        if name in _EXPAND:
            column = self._literal(args[1], scope) if len(args) > 1 else None
            names = self._texts(args[2], scope) if len(args) > 2 else None
            renamed = self._texts(args[3], scope) if len(args) > 3 else names
            if column is None or names is None or renamed is None or len(renamed) != len(names):
                return first.unknown_columns(why)
            nested = first.nested.get(column.lower()) if name == "Table.ExpandTableColumn" else None
            columns = dict(first.columns)
            for original, new in zip(names, renamed, strict=True):
                if nested is None:
                    columns[new.lower()] = why
                else:
                    columns[new.lower()] = () if nested.not_dbt else nested.lookup(original)
            return replace(first, columns=columns, nested=dict(first.nested))
        if name == "Table.Group":
            keys = self._texts(args[1], scope) if len(args) > 1 else None
            if keys is None:
                return first.unknown_columns(why)
            kept = {k.lower(): first.lookup(k) for k in keys}
            return Source(list(first.reads), kept, why, list(first.unknowns))
        if name in _COMBINE:
            if other is None:
                other = (
                    self._table(self._value(args[2], scope), scope, args[2])
                    if len(args) > 2
                    else why
                )
            return self._joined(first, other).unknown_columns(why)
        return first.unknown_columns(why)

    def _keys_from(
        self, joined: Source, other: Source, by: int, args: list[Node], scope: _Scope
    ) -> None:
        """In an ``Inner`` or ``RightOuter`` join, each value the first table's keys keep is one
        of the second table's keys: each key of the first, which no dbt table gave, reads the
        second's (LP-9r9)."""
        kind = args[5]
        written = kind.name.removeprefix("JoinKind.") if isinstance(kind, Ident) else None
        if isinstance(kind, Literal):
            written = _JOIN_KINDS.get(kind.value)
        if written not in _KEYS_FROM_THE_SECOND:
            return
        first_keys, second_keys = self._texts(args[1], scope), self._texts(args[3], scope)
        if first_keys is None or second_keys is None or len(first_keys) != len(second_keys):
            return
        second = _shifted(other, by)
        for mine, theirs in zip(first_keys, second_keys, strict=True):
            joined.columns[mine.lower()] = second.lookup(theirs)

    def _joined(self, first: Source, other: Source | _NotDbt | Unknown) -> Source:
        """``first``, with what ``other`` reads too; its columns are still ``first``'s."""
        joined = Source(
            list(first.reads),
            dict(first.columns),
            first.rest,
            list(first.unknowns),
            False,
            dict(first.nested),
        )
        if isinstance(other, Source):
            joined.reads += other.reads
            joined.unknowns += other.unknowns
        elif isinstance(other, Unknown):
            joined.unknowns.append(other)
        return joined

    def _combine(self, values: list[_Value], scope: _Scope, node: Node, name: str) -> _Value:
        """Tables appended to each other: what each reads, and no column's source known."""
        line = self._line(scope, node)
        why = Unknown(
            UnknownCategory.NOT_LITERAL,
            f"the column comes from {name}, at line {line}, which appends tables",
            scope.file,
            line,
        )
        tables = [self._table(v, scope, node) for v in values]
        found = [t for t in tables if isinstance(t, Source)]
        unknowns = [t for t in tables if isinstance(t, Unknown)]
        if not found and not unknowns:
            return _NotDbt(name)
        if not found:
            return unknowns[0]
        reads = [read for table in found for read in table.reads]
        more = [u for table in found for u in table.unknowns] + unknowns
        return Source(reads, {}, why, more)

    def _source(self, value: _Value, scope: _Scope, line: int) -> Source:
        """A partition's value, as what it reads."""
        table = self._table(value, scope, Other("", line))
        if isinstance(table, Source):
            return table
        if isinstance(table, _NotDbt):
            return Source(not_dbt=True)
        return Source(unknowns=[table], rest=table)

    def _added(self, node: Node, first: Source, scope: _Scope, why: Unknown) -> ColumnSource:
        """Where a column ``Table.AddColumn`` adds comes from: the columns its ``each`` names,
        when it is made of them and values (LP-8xgs); else ``why``."""
        if not (isinstance(node, Other) and node.kind == "each" and len(node.parts) == 1):
            return why
        names = self._fields(node.parts[0], scope)
        if names is None:
            return why
        found: list[tuple[int, str]] = []
        for column in names:
            source = first.lookup(column)
            if isinstance(source, Unknown):
                return source
            found.extend(source)
        return tuple(dict.fromkeys(found))

    def _fields(self, node: Node, scope: _Scope) -> list[str] | None:
        """The fields of its row that an ``each``'s body names, ``[Amount]``, in order and once
        each; None when it may read anything else: the row whole (``_``), another step, a
        parameter, a function of the model's own M, or one of the library's that takes a table or
        a source. Walked with a stack."""
        found: dict[str, str] = {}
        waiting = [node]
        while waiting:
            current = waiting.pop()
            if isinstance(current, (Text, Literal)):
                continue
            if isinstance(current, Other) and current.kind == "field":
                name = current.parts[0]
                if not isinstance(name, Text):  # pragma: no cover - the parser gives one
                    return None
                found.setdefault(name.value.lower(), name.value)
            elif isinstance(current, Other) and current.kind in _OF_VALUES_KINDS:
                waiting.extend(reversed(current.parts))
            elif isinstance(current, Binary):
                waiting.extend((current.right, current.left))
            elif isinstance(current, ListOf):
                waiting.extend(reversed(current.items))
            elif isinstance(current, Call) and self._of_values(current.function, scope):
                waiting.extend(reversed(current.args))
            elif not self._of_values(current, scope):
                return None  # a record, a function, another each, a step, or the row whole
        return list(found.values())

    def _of_values(self, node: Node, scope: _Scope) -> bool:
        """Whether a name is the library's, of a function or a value that takes and gives values
        only, as ``Date.StartOfMonth`` and ``Occurrence.First`` are, and not the model's own."""
        if not isinstance(node, Ident) or "." not in node.name:
            return False
        return node.name.split(".", 1)[0] in _OF_VALUES and not self._defined(node.name, scope)

    def _pairs(self, node: Node, scope: _Scope) -> list[tuple[str, str]] | None:
        """``{"old", "new"}`` or ``{{"old", "new"}, ...}``, as literal text."""
        if not isinstance(node, ListOf):
            return None
        if len(node.items) == 2 and all(isinstance(i, (Text, Ident)) for i in node.items):
            pair = self._texts(node, scope)
            return [(pair[0], pair[1])] if pair is not None else None
        out = []
        for item in node.items:
            pair = self._texts(item, scope) if isinstance(item, ListOf) else None
            if pair is None or len(pair) != 2:
                return None
            out.append((pair[0], pair[1]))
        return out

    def _texts(self, node: Node, scope: _Scope) -> list[str] | None:
        """Literal text, or a list of it."""
        if isinstance(node, ListOf):
            out = []
            for item in node.items:
                value = self._literal(item, scope)
                if value is None:
                    return None
                out.append(value)
            return out
        value = self._literal(node, scope)
        return [value] if value is not None else None

    def _literal(self, node: Node, scope: _Scope) -> str | None:
        if isinstance(node, Text):
            return node.value
        if isinstance(node, Ident):
            value = self._value(node, scope)
            return value.value if isinstance(value, _Text) else None
        return None

    # Records

    def _line(self, scope: _Scope, node: Node) -> int:
        line = getattr(node, "line", 1) or 1
        return scope.base + line - 1

    def _unknown(
        self, category: UnknownCategory, reason: str, scope: _Scope, node: Node
    ) -> Unknown:
        return Unknown(category, reason, scope.file, self._line(scope, node))


def _shifted(source: Source, by: int) -> Source:
    """A joined table's columns, its reads now after the first table's."""

    def shift(found: ColumnSource) -> ColumnSource:
        return found if isinstance(found, Unknown) else tuple((i + by, n) for i, n in found)

    return Source(
        list(source.reads),
        {k: shift(v) for k, v in source.columns.items()},
        source.rest + by if isinstance(source.rest, int) else source.rest,
        list(source.unknowns),
        source.not_dbt,
        {k: _shifted(v, by) for k, v in source.nested.items()},
    )


def _is_parameter(meta: Node) -> bool:
    if not isinstance(meta, Record):
        return False
    flag = meta.get("IsParameterQuery")
    return isinstance(flag, Literal) and flag.value == "true"


def _case_only(node: Node) -> bool:
    """Whether a function over column names changes only their case: ``Text.Lower``, or
    ``each Text.Lower(_)``, with a culture or without."""
    if isinstance(node, Ident):
        return node.name in _CASE_ONLY
    if isinstance(node, Other) and node.kind == "each" and len(node.parts) == 1:
        body = node.parts[0]
        return (
            isinstance(body, Call)
            and isinstance(body.function, Ident)
            and body.function.name in _CASE_ONLY
            and 1 <= len(body.args) <= 2
            and isinstance(body.args[0], Ident)
            and body.args[0].name == "_"
        )
    return False
