"""Extract table references from SQL statements.

Ported from data-capsule ``backend/src/parsers/sql_parser.py`` (commit 5e57fcc). Changes:

- References to a CTE by name are no longer reported as table reads, where SQL sees the CTE.
- DROP reads sqlglot 30's list of dropped tables; the old code failed on every DROP.
- Tokenizer errors are reported like parse errors, without a logged traceback.
- ``match_table_to_capsule_urn`` is gone with the server's URNs (design section 5.1).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError

logger = logging.getLogger(__name__)


@dataclass
class TableReference:
    """A table reference extracted from SQL."""

    schema: str | None
    table: str
    database: str | None = None
    alias: str | None = None

    @property
    def qualified_name(self) -> str:
        """``database.schema.table``, leaving out the parts that are absent."""
        return ".".join(part for part in (self.database, self.schema, self.table) if part)


@dataclass
class SqlParseResult:
    """Result of parsing one SQL statement."""

    reads: list[TableReference] = field(default_factory=list)
    writes: list[TableReference] = field(default_factory=list)
    operation_type: str | None = None  # select, insert, update, merge, delete, create, drop, ...
    is_valid: bool = True
    errors: list[str] = field(default_factory=list)


def extract_table_reference(table_exp: exp.Table) -> TableReference:
    """Build a TableReference from a sqlglot Table expression."""
    return TableReference(
        database=table_exp.catalog or None,
        schema=table_exp.db or None,
        table=table_exp.name,
        alias=table_exp.alias or None,
    )


def is_table(node: exp.Expression | None) -> bool:
    """A table by its name, not a Snowflake stage (``@stage``) or a function that gives rows, such
    as ``read_files(...)``, which sqlglot also parses as one."""
    return isinstance(node, exp.Table) and isinstance(node.this, exp.Identifier)


def source_tables(ast: exp.Expression, exclude: exp.Expression | None = None) -> list[exp.Table]:
    """Every table in the statement except ``exclude`` and references to its own CTEs."""
    ctes = _cte_references(ast) if ast.find(exp.CTE) is not None else frozenset()
    return [t for t in ast.find_all(exp.Table) if t is not exclude and id(t) not in ctes]


# The CTEs a WITH names, each with its place in it; how many of them are seen; and the WITHs around
_Scope = tuple[dict[str, int], int, "_Scope | None"]


def _cte_references(ast: exp.Expression) -> set[int]:
    """The ``id`` of each table node whose unqualified name is a CTE's where it stands. A CTE is not
    seen by its own query, nor by those before it, unless it is recursive: in ``WITH orders AS
    (SELECT * FROM orders)`` the inner ``orders`` is the table (LP-255.3)."""
    found: set[int] = set()
    left: list[tuple[exp.Expression, _Scope | None]] = [(ast, None)]
    while left:
        node, scope = left.pop()
        own = node.args.get("with_")
        if isinstance(own, exp.With):
            names: dict[str, int] = {}
            for i, cte in enumerate(own.expressions):
                names.setdefault(cte.alias_or_name.lower(), i)
            every = len(own.expressions)
            for i, cte in enumerate(own.expressions):
                left.append((cte, (names, every if own.recursive else i, scope)))
            scope = (names, every, scope)
        if isinstance(node, exp.Table) and not node.db and not node.catalog:
            around, name = scope, node.name.lower()
            while around is not None:
                names, seen, around = around
                if names.get(name, seen) < seen:
                    found.add(id(node))
                    break
        left += [(child, scope) for child in node.iter_expressions() if child is not own]
    return found


def parse_sql(sql: str, dialect: str = "postgres") -> SqlParseResult:
    """Parse one SQL statement into the tables it reads and writes.

    Args:
        sql: the SQL statement
        dialect: a sqlglot dialect (postgres, snowflake, bigquery, duckdb, ...)
    """
    result = SqlParseResult()

    if not sql or not sql.strip():
        result.is_valid = False
        result.errors.append("Empty SQL statement")
        return result

    try:
        ast = parse_one(sql, dialect=dialect)

        if isinstance(ast, exp.Select):
            result.operation_type = "select"
            result.reads.extend(extract_table_reference(t) for t in source_tables(ast))

        elif isinstance(ast, exp.Insert):
            result.operation_type = "insert"
            # The target can be a Table, or a Schema wrapping one when columns are listed
            target = ast.this.this if isinstance(ast.this, exp.Schema) else ast.this
            if isinstance(target, exp.Table):
                result.writes.append(extract_table_reference(target))
            else:
                target = None
            result.reads.extend(extract_table_reference(t) for t in source_tables(ast, target))

        elif isinstance(ast, exp.Update):
            result.operation_type = "update"
            # UPDATE both reads and writes its target
            if isinstance(ast.this, exp.Table):
                result.writes.append(extract_table_reference(ast.this))
                result.reads.append(extract_table_reference(ast.this))
            result.reads.extend(extract_table_reference(t) for t in source_tables(ast, ast.this))

        elif isinstance(ast, exp.Merge):
            result.operation_type = "merge"
            if isinstance(ast.this, exp.Table):
                result.writes.append(extract_table_reference(ast.this))
            using = ast.args.get("using")
            if using is not None:
                result.reads.extend(extract_table_reference(t) for t in using.find_all(exp.Table))
            else:
                written = {ref.qualified_name for ref in result.writes}
                for table in source_tables(ast):
                    ref = extract_table_reference(table)
                    if ref.qualified_name not in written:
                        result.reads.append(ref)

        elif isinstance(ast, exp.Delete):
            result.operation_type = "delete"
            # DELETE both reads and writes its target
            if isinstance(ast.this, exp.Table):
                result.writes.append(extract_table_reference(ast.this))
                result.reads.append(extract_table_reference(ast.this))

        elif isinstance(ast, exp.Create):
            result.operation_type = "create"
            target = ast.this.this if isinstance(ast.this, exp.Schema) else ast.this
            if isinstance(target, exp.Table):
                result.writes.append(extract_table_reference(target))
            else:
                target = None
            result.reads.extend(extract_table_reference(t) for t in source_tables(ast, target))

        elif isinstance(ast, exp.Drop):
            result.operation_type = "drop"
            # sqlglot 30 keeps dropped tables in a list (DROP TABLE a, b), not in `this`
            result.writes.extend(extract_table_reference(t) for t in ast.find_all(exp.Table))

        elif isinstance(ast, exp.Copy):
            result.operation_type = "copy"
            # COPY INTO a table FROM files loads it; COPY a table TO a file, or INTO a stage FROM
            # it, unloads it. What it copies from may be a query of other tables
            target = ast.this if is_table(ast.this) else None
            if target is not None:
                side = result.writes if ast.args.get("kind") else result.reads
                side.append(extract_table_reference(target))
            for source in ast.args.get("files") or []:
                tables = [source] if isinstance(source, exp.Table) else source.find_all(exp.Table)
                result.reads.extend(extract_table_reference(t) for t in tables if is_table(t))

        elif isinstance(ast, exp.Use):
            # USE names the catalog, schema or warehouse the statements after it run in: no table
            result.operation_type = "use"

        else:
            result.operation_type = "unknown"
            # Best effort: every table is a read
            result.reads.extend(extract_table_reference(t) for t in source_tables(ast))

        # Remove duplicates while preserving order
        result.reads = list({ref.qualified_name: ref for ref in result.reads}.values())
        result.writes = list({ref.qualified_name: ref for ref in result.writes}.values())

    except SqlglotError as e:
        result.is_valid = False
        result.errors.append(f"SQL parse error: {e}")
        logger.warning("Failed to parse SQL: %s", e)
    except Exception as e:  # sqlglot can raise others on hostile input
        result.is_valid = False
        result.errors.append(f"Unexpected error: {e}")
        logger.exception("Unexpected error parsing SQL")

    return result


def parse_sql_file(file_path: str, dialect: str = "postgres") -> SqlParseResult:
    """Parse the SQL in a file."""
    try:
        with open(file_path, encoding="utf-8") as f:
            sql = f.read()
    except FileNotFoundError:
        result = SqlParseResult(is_valid=False)
        result.errors.append(f"File not found: {file_path}")
        return result
    except (OSError, UnicodeDecodeError) as e:
        result = SqlParseResult(is_valid=False)
        result.errors.append(f"Error reading file: {e}")
        return result
    return parse_sql(sql, dialect=dialect)
