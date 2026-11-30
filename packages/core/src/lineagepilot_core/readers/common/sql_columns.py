"""Which table columns each output column of a query comes from, without a catalog.

Shared by the BI readers' SQL: a LookML derived table (task 9.4) and a Power BI native query (task
9.6). The query is traced as compiled SQL is (``sqlglot.lineage``), but with an empty schema: a
column is traced when the SQL says which table it is from, or reads one table, through CTEs and
subqueries; and ``SELECT *`` from one table passes that table's columns on by name.

A table whose name holds a reader's placeholder (``lp_ref_<n>``, a LookML reference to another
view's table) cannot be traced to dbt, so a column from it is not traced either.
"""

from __future__ import annotations

import re
from typing import Any

# A reader's placeholder for a name sqlglot cannot read, such as ${view.SQL_TABLE_NAME}
PLACEHOLDER = re.compile(r"lp_ref_(\d+)", re.IGNORECASE)

# A table's name, as [database, schema, table], None where the SQL leaves a part out
Parts = tuple[str | None, ...]


def trace_columns(tree: Any, dialect: str | None) -> dict[str, Any] | None:
    """Each output column of ``tree``, a parsed query, with the table columns it comes from, each
    ``[[database, schema, table], column]``; None for one that cannot be traced; ``*``, the one
    table a ``SELECT *`` passes on whole; and None for them all if its columns cannot be known,
    as for a ``UNION``, whose columns are by position."""
    from sqlglot import exp
    from sqlglot.lineage import lineage
    from sqlglot.schema import MappingSchema

    if not isinstance(tree, exp.Select):
        return None
    try:
        nodes = lineage(
            None,
            tree,
            MappingSchema({}, dialect=dialect),
            dialect=dialect,
            trim_selects=False,
            copy=False,
        )
    except Exception:  # sqlglot raises several types; the columns are then not known
        return None
    if not isinstance(nodes, dict):  # pragma: no cover - a dict for column=None
        return None
    memo: dict[int, set[tuple[Parts, str]]] = {}
    out: dict[str, Any] = {}
    for name, node in nodes.items():
        if name == "*":
            # SELECT * from one table passes its columns on by name: "*" is that table
            star = _star_table(node)
            if star is None:
                return None
            out["*"] = list(star)
            continue
        try:
            found = _sources(node, None, memo)
        except _Untraced:
            out[name] = None
            continue
        out[name] = [[list(parts), column] for parts, column in sorted(found, key=str)]
    return out


class _Untraced(Exception):
    pass


def _sources(
    node: Any, wanted: str | None, memo: dict[int, set[tuple[Parts, str]]]
) -> set[tuple[Parts, str]]:
    """The table columns under a lineage node. ``wanted`` is the column a ``*`` below passes
    on. A column sqlglot cannot place, as an unqualified one over two tables, is untraced."""
    from sqlglot import exp

    key = id(node) if wanted is None else hash((id(node), wanted))
    if key in memo:
        return memo[key]
    name = _last_part(node.name)
    if not node.downstream:
        source = node.source
        if isinstance(source, exp.Table):
            column = wanted if name == "*" else name
            parts = [p.name for p in source.parts]
            unnamed = not parts or not parts[-1]  # a table function
            if (
                column is None
                or column == "*"
                or unnamed
                or any(PLACEHOLDER.search(p) for p in parts)
            ):
                raise _Untraced  # an unnamed column, or another view's table
            padded: list[str | None] = [None, None, *parts]
            found = {(tuple(padded[-3:]), column)}
        elif isinstance(source, exp.Placeholder) or node.expression.find(exp.Column):
            raise _Untraced
        else:
            found = set()  # a constant, or a count of rows
    else:
        found = set()
        for child in node.downstream:
            found |= _sources(child, name if name != "*" else wanted, memo)
    memo[key] = found
    return found


def _star_table(node: Any) -> Parts | None:
    """The one table a ``*`` reads, through CTEs and subqueries; None if it reads several."""
    from sqlglot import exp

    tables: set[Parts] = set()
    waiting = [node]
    while waiting:
        current = waiting.pop()
        if current.downstream:
            waiting.extend(current.downstream)
        elif isinstance(current.source, exp.Table):
            parts = [p.name for p in current.source.parts]
            if not parts or not parts[-1] or any(PLACEHOLDER.search(p) for p in parts):
                return None  # a table function, or another view's table
            padded: list[str | None] = [None, None, *parts]
            tables.add(tuple(padded[-3:]))
        else:
            return None
    return next(iter(tables)) if len(tables) == 1 else None


def _last_part(name: str) -> str:
    """A lineage node's column: ``id`` of ``orders.id``."""
    return name.rsplit(".", 1)[-1].strip('"`[]')
