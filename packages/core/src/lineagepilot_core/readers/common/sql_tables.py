"""The tables a SQL text reads and writes, for the readers of pipelines: an Airflow SQL operator's
statements (task 5.3), and a Databricks job's SQL file or SQL notebook (task 10.5).

A ``{{ ... }}`` template, which Airflow's Jinja and a Databricks SQL task's parameters both fill in
when the task runs, stands for a value in the statement: a table named by one cannot be known. A
``{% ... %}`` block can change the statements themselves, so SQL with one is not read at all.

A privilege, ``GRANT`` or ``REVOKE``, reads and writes no table's data, so it gives no table.
``TRUNCATE TABLE`` empties its tables, so it writes them and reads none (LP-zhmh).
"""

from __future__ import annotations

from sqlglot import exp, parse
from sqlglot.errors import SqlglotError

from lineagepilot_core.parsers.sql_parser import parse_sql
from lineagepilot_core.readers.common import delimited

# ``{{ … }}`` and ``{% … %}``, found as the lazy patterns ``\{\{.*?\}\}`` and ``\{%.*?%\}`` find
# them, in linear time: the patterns took 3.3 s for 40 KB of ``{{`` (12.3)
_TEMPLATE_EXPRESSION = (("{{", "}}"),)
_TEMPLATE_BLOCK = (("{%", "%}"),)
_PLACEHOLDER = "__lp_jinja__"

# A table's name: [database, schema, table], None where the SQL leaves a part out
Table = list[str | None]

# Statements that read and write no table's data, though they name a table or a schema
_NO_DATA = (exp.Grant, exp.Revoke)


def tables_of(sql: str, dialect: str | None) -> tuple[list[Table], list[Table]] | str:
    """The tables a statement reads and writes, each ``[database, schema, table]``; or why not."""
    if delimited.found(sql, _TEMPLATE_BLOCK):
        return "the SQL has a Jinja block, so its statements are only known at run time"
    text = delimited.sub(sql, _TEMPLATE_EXPRESSION, lambda _: _PLACEHOLDER)
    reads: list[Table] = []
    writes: list[Table] = []
    try:
        trees = [t for t in parse(text, dialect=dialect) if t is not None]
    except (SqlglotError, ValueError, RecursionError, MemoryError) as e:
        return f"the SQL cannot be parsed: {type(e).__name__}"
    if not trees:
        return "the SQL is empty"
    for tree in trees:
        if isinstance(tree, _NO_DATA):
            continue
        if isinstance(tree, exp.TruncateTable):
            found = _truncated(tree, dialect)
            if isinstance(found, str):
                return found
            writes += found
            continue
        if not isinstance(
            tree,
            (
                exp.Select,
                exp.Union,
                exp.Insert,
                exp.Update,
                exp.Merge,
                exp.Delete,
                exp.Create,
                exp.Drop,
            ),
        ):
            tree_tables = list(tree.find_all(exp.Table))
            if not tree_tables:
                continue
        found = _tables(tree, dialect)
        if isinstance(found, str):
            return found
        reads += found[0]
        writes += found[1]
    return reads, writes


def _tables(tree: exp.Expression, dialect: str | None) -> tuple[list[Table], list[Table]] | str:
    """The tables one statement reads and writes, as the SQL parser names them; or why not."""
    parsed = parse_sql(tree.sql(dialect=dialect), dialect=dialect or "")
    if not parsed.is_valid:
        return "the SQL cannot be parsed"
    reads: list[Table] = []
    writes: list[Table] = []
    for side, out in ((parsed.reads, reads), (parsed.writes, writes)):
        for ref in side:
            if _PLACEHOLDER in ref.qualified_name:
                shown = ref.qualified_name.replace(_PLACEHOLDER, "{{ ... }}")
                return f"a table name is a template: {shown}"
            out.append([ref.database, ref.schema, ref.table])
    return reads, writes


def _truncated(tree: exp.TruncateTable, dialect: str | None) -> list[Table] | str:
    """The tables a ``TRUNCATE`` empties, each named as a ``DELETE`` of it would name it."""
    if tree.args.get("is_database"):
        names = ", ".join(t.sql(dialect=dialect) for t in tree.expressions)
        return f"the SQL truncates the database {names}, whose tables are not named"
    writes: list[Table] = []
    for table in tree.expressions:
        found = _tables(exp.delete(table.copy(), dialect=dialect), dialect)
        if isinstance(found, str):
            return found
        writes += found[1]
    return writes
