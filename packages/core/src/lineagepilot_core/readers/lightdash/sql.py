"""Lightdash's SQL, read in the reader's child process (LP-1l6).

A table's dimensions, metrics and joins, and a chart's custom fields, say what they read in SQL:
``${TABLE}.<column>``, ``${field}`` and ``${table.field}``, and columns. sqlglot's cost on a
crafted expression has no useful bound (audit LP-SEC-05), so the SQL is parsed here, in the child
process, within its time and memory limits, and never in the server. ``read_sql`` gives what an
expression names, in order, and the linker finds each name in the graph (``link``):

- ``{"field": name}``: ``${name}``, a field of the table or of a table it joins;
- ``{"column": name}``: a column of the table, bare or as ``${TABLE}.<name>``;
- ``{"column": name, "table": alias, "text": sql}``: a column of another alias, which the linker
  follows only when the alias is the table's own name.

SQL that cannot be read is ``{"category": ..., "reason": ...}`` instead: one that does not parse,
or has a subquery. Past ``MAX_SQL_TOTAL`` characters in one read, the rest is not parsed, which is
``limit`` (LP-257.3.2): each expression is short, but a manifest can hold any number of them.

Lightdash's own values, ``${ld.parameters.<name>}`` or a user's ``${lightdash.attributes.<name>}``,
are values, not reads: Lightdash puts each in the SQL as a quoted string (``replaceLightdashValues``
at 3.240.3), so it is read as a string, and names no column (LP-l76).

The child finds the tables' SQL in the manifest without decoding it whole: every value of a
``sql`` or ``sql_on`` key, which is where Lightdash's ``meta`` keeps it (``string_values``). The
linker writes ``${TABLE}.<column>`` itself for a column with no SQL of its own, and reads that
without SQL.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Any

from lineagepilot_core.parsers.sql_lineage import short_error
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.placeholders import REF, stands_for

# A field's SQL longer than this is not parsed, as for the semantic layer's expressions
MAX_SQL_CHARS = 10_000
# SQL parsed in one read, in characters: sqlglot reads about 0.7 MB a second, and the child process
# has 120 seconds
MAX_SQL_TOTAL = 16 * 1024 * 1024
# The keys of a dbt model's ``meta`` whose values are Lightdash SQL (tables.py)
MANIFEST_KEYS = ("sql", "sql_on")
TABLE_PREFIX = "${TABLE}."
# A column named outright, which needs no parsing
TABLE_COLUMN = re.compile(r"\s*\$\{TABLE\}\.(\w+)\s*")
# A field's name in SQL, ``${field}`` or ``${table.field}``, but for Lightdash's own values. The
# linker finds them too, for the tables a query joins (LP-l40e): Lightdash finds them by this
# pattern, not by parsing
REFERENCE = re.compile(r"\$\{((?!(?:lightdash|ld)\.)[a-zA-Z0-9_.-]+)\}")
# Lightdash's own values, put in the SQL as a quoted string (compiler/parameters.ts)
_VALUE = re.compile(r"\$\{(?:lightdash|ld)\.[a-zA-Z0-9_.-]+\}")
_VALUE_TEXT = "'lp_value'"
_TABLE_ALIAS = "lp_table"


def needs_reading(sql: str) -> bool:
    """Whether the linker asks what ``sql`` reads: it reads a column named outright itself, and
    SQL over the limit not at all."""
    return len(sql) <= MAX_SQL_CHARS and TABLE_COLUMN.fullmatch(sql) is None


def read_all(texts: Iterable[str], dialect: str | None) -> list[dict[str, Any]]:
    """What each expression reads, in ``dialect``, once each, in the order of their text."""
    out: list[dict[str, Any]] = []
    parsed = 0
    for text in sorted(set(texts)):
        if not needs_reading(text):
            continue
        parsed += len(text)
        if parsed > MAX_SQL_TOTAL:
            reason = (
                f"the workspace has over {MAX_SQL_TOTAL // 2**20} MB of SQL, and this was not read"
            )
            out.append({"sql": text, "category": UnknownCategory.LIMIT.value, "reason": reason})
        else:
            out.append(read_sql(text, dialect))
    return out


def read_sql(sql: str, dialect: str | None) -> dict[str, Any]:
    """What ``sql`` names, as the linker takes it (see the module's description)."""
    references: list[str] = []

    def placeholder(found: re.Match[str]) -> str:
        references.append(found.group(1))
        return REF.format(len(references) - 1)

    text = _VALUE.sub(_VALUE_TEXT, sql.replace("${TABLE}", _TABLE_ALIAS))
    text = REFERENCE.sub(placeholder, text)
    if not text.replace(_TABLE_ALIAS, "").strip() and not references:
        return {"sql": sql, "reads": []}
    from sqlglot import exp, parse_one

    try:
        tree = parse_one(text, read=dialect)
    except Exception as error:  # sqlglot raises several types; hostile SQL recurses deeply
        return _unreadable(sql, f"the SQL cannot be parsed: {short_error(error)}")
    if tree is None or tree.find(exp.Query, exp.Subquery) is not None:
        return _unreadable(sql, "the SQL has a subquery, so what it reads is not known")
    reads: list[dict[str, str]] = []
    for column in tree.find_all(exp.Column):
        placed = stands_for(column.name, references) if not column.table else None
        if placed is not None:
            reads.append({"field": placed})
        elif not column.table or column.table.lower() == _TABLE_ALIAS:
            if column.name:
                reads.append({"column": column.name})
        else:
            reads.append(
                {"column": column.name, "table": column.table, "text": column.sql(dialect=dialect)}
            )
    return {"sql": sql, "reads": reads}


def _unreadable(sql: str, reason: str) -> dict[str, Any]:
    return {"sql": sql, "category": UnknownCategory.SQL.value, "reason": reason}
