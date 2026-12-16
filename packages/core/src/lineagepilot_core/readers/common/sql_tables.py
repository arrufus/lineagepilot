"""The tables a SQL text reads and writes, for the readers of pipelines: an Airflow SQL operator's
statements (task 5.3), and a Databricks job's SQL file or SQL notebook (task 10.5).

A ``{{ ... }}`` template, which Airflow's Jinja and a Databricks SQL task's parameters both fill in
when the task runs, stands for a value in the statement: a table named by one cannot be known. A
``{% ... %}`` block can change the statements themselves, so SQL with one is not read at all.
"""

from __future__ import annotations

import re

from sqlglot import exp, parse
from sqlglot.errors import SqlglotError

from lineagepilot_core.parsers.sql_parser import parse_sql

_TEMPLATE_EXPRESSION = re.compile(r"\{\{.*?\}\}", re.S)
_TEMPLATE_BLOCK = re.compile(r"\{%.*?%\}", re.S)
_PLACEHOLDER = "__lp_jinja__"

# A table's name: [database, schema, table], None where the SQL leaves a part out
Table = list[str | None]


def tables_of(sql: str, dialect: str | None) -> tuple[list[Table], list[Table]] | str:
    """The tables a statement reads and writes, each ``[database, schema, table]``; or why not."""
    if _TEMPLATE_BLOCK.search(sql):
        return "the SQL has a Jinja block, so its statements are only known at run time"
    text = _TEMPLATE_EXPRESSION.sub(_PLACEHOLDER, sql)
    reads: list[Table] = []
    writes: list[Table] = []
    try:
        trees = [t for t in parse(text, dialect=dialect) if t is not None]
    except (SqlglotError, ValueError, RecursionError, MemoryError) as e:
        return f"the SQL cannot be parsed: {type(e).__name__}"
    if not trees:
        return "the SQL is empty"
    for tree in trees:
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
        parsed = parse_sql(tree.sql(dialect=dialect), dialect=dialect or "")
        if not parsed.is_valid:
            return "the SQL cannot be parsed"
        for side, out in ((parsed.reads, reads), (parsed.writes, writes)):
            for ref in side:
                if _PLACEHOLDER in ref.qualified_name:
                    shown = ref.qualified_name.replace(_PLACEHOLDER, "{{ ... }}")
                    return f"a table name is a template: {shown}"
                out.append([ref.database, ref.schema, ref.table])
    return reads, writes
