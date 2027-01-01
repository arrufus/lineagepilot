"""Which table columns each output column of a query comes from, without a catalog.

Shared by the BI readers' SQL: a LookML derived table (task 9.4) and a Power BI native query (task
9.6). The query is traced as compiled SQL is (``sqlglot.lineage``), but with an empty schema: a
column is traced when the SQL says which table it is from, or reads one table, through CTEs and
subqueries; and ``SELECT *`` from one table passes that table's columns on by name.

A table whose name holds a reader's placeholder (``lp_ref_<n>``, a LookML reference to another
view's table) cannot be traced to dbt, so a column from it is not traced either. With
``placeholders``, a table named by one placeholder alone is kept, as its name, for the reader to
follow: a LookML derived table's columns that come from another view's table (LP-vyq).

With no schema, sqlglot's lineage stops at a CTE or subquery that selects ``*`` beside other
columns, such as ``SELECT *, ROW_NUMBER() OVER (…) AS RN FROM t``, and at an aggregate whose alias
is its column's name, as ``SUM(P) AS P`` is. A column it leaves untraced is traced again on the
query itself (LP-f9r): to the select's column of that name, or else through its ``*`` from its one
source, a table, a CTE or a subquery, by name. A column whose table is not said, over two sources,
and a column under a subquery or a set operation, stay untraced.
"""

from __future__ import annotations

import re
from typing import Any

# A reader's placeholder for a name sqlglot cannot read, such as ${view.SQL_TABLE_NAME}
PLACEHOLDER = re.compile(r"lp_ref_(\d+)", re.IGNORECASE)

# A table's name, as [database, schema, table], None where the SQL leaves a part out
Parts = tuple[str | None, ...]
# CTEs and subqueries followed inside each other, for one column
MAX_DEPTH = 50


def trace_columns(
    tree: Any, dialect: str | None, placeholders: bool = False
) -> dict[str, Any] | None:
    """Each output column of ``tree``, a parsed query, with the table columns it comes from, each
    ``[[database, schema, table], column]``; None for one that cannot be traced; ``*``, the one
    table a ``SELECT *`` passes on whole; and None for them all if its columns cannot be known,
    as for a ``UNION``, whose columns are by position. With ``placeholders``, a table named by one
    placeholder alone is ``[None, None, "lp_ref_<n>"]``, and its columns are traced to it."""
    from sqlglot import exp
    from sqlglot.lineage import lineage
    from sqlglot.schema import MappingSchema

    if not isinstance(tree, exp.Select):
        return None
    query = _Query(tree.copy(), dialect, placeholders)  # lineage qualifies the tree in place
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
    memo: dict[tuple[int, str | None], set[tuple[Parts, str]]] = {}
    out: dict[str, Any] = {}
    for name, node in nodes.items():
        if name == "*":
            # SELECT * from one table passes its columns on by name: "*" is that table
            star = _star_table(node, placeholders)
            if star is None:
                return None
            out["*"] = list(star)
            continue
        try:
            found = _sources(node, None, memo, placeholders)
        except _Untraced:
            try:
                found = query.column(query.tree, name, 0)
            except _Untraced:
                out[name] = None
                continue
        out[name] = [[list(parts), column] for parts, column in sorted(found, key=str)]
    return out


class _Query:
    """A column traced on the query itself, where sqlglot's lineage leaves it (LP-f9r): on the
    query as written, since qualifying it can rewrite it, as it rewrites ``WITH v (x, k) AS
    (SELECT *, 1 AS k …)``, with its names normalized as lineage normalizes them."""

    def __init__(self, tree: Any, dialect: str | None, placeholders: bool) -> None:
        self.tree = tree
        self.dialect = dialect
        self.normalized = False
        self.placeholders = placeholders
        # Each select's column, once: None where it is untraced
        self.memo: dict[tuple[int, str], set[tuple[Parts, str]] | None] = {}

    def column(self, select: Any, wanted: str, depth: int) -> set[tuple[Parts, str]]:
        """The table columns that ``select``'s column ``wanted`` comes from."""
        if not self.normalized:
            from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

            normalize_identifiers(self.tree, dialect=self.dialect)
            self.normalized = True
        key = (id(select), wanted.lower())
        if key not in self.memo:
            try:
                self.memo[key] = self._column(select, wanted, depth)
            except _Untraced:
                self.memo[key] = None
        found = self.memo[key]
        if found is None:
            raise _Untraced
        return found

    def _column(self, select: Any, wanted: str, depth: int) -> set[tuple[Parts, str]]:
        from sqlglot import exp

        if depth > MAX_DEPTH or not isinstance(select, exp.Select):
            raise _Untraced  # a set operation's columns are by position
        sources = self._sources(select)
        stars = []
        for projection in select.expressions:
            star = projection.this if isinstance(projection, exp.Column) else projection
            if isinstance(star, exp.Star):
                if any(star.args.get(key) for key in star.arg_types):
                    raise _Untraced  # EXCLUDE, REPLACE or RENAME changes what it passes on
                stars.append(projection)
            elif projection.alias_or_name.lower() == wanted.lower():
                return self._expression(projection, sources, depth)
        if len(stars) != 1:
            raise _Untraced  # no column of that name, or two stars that may both have it
        [star] = stars
        table = star.table.lower() if isinstance(star, exp.Column) else None
        return self._from(_source(sources, table), wanted, depth)

    def _sources(self, select: Any) -> dict[str, Any]:
        """What ``select`` reads, by the name its columns give each: a table, a query, or None
        for one whose columns cannot be known."""
        from sqlglot import exp

        out: dict[str, Any] = {}
        items = [select.args.get("from_"), *(select.args.get("joins") or [])]
        for i, item in enumerate(items):
            source = item.this if item is not None else None
            if source is None:
                continue
            name = source.alias_or_name.lower() or f"\0{i}"
            if not isinstance(source, (exp.Table, exp.Subquery)) or source.args.get("pivots"):
                out[name] = None  # a table function, VALUES, LATERAL or a PIVOT
            elif _renamed(source):
                out[name] = None  # AS q (a, b) names its columns anew
            else:
                out[name] = source if isinstance(source, exp.Table) else source.this
        return out

    def _from(self, source: Any, wanted: str, depth: int) -> set[tuple[Parts, str]]:
        from sqlglot import exp

        if not isinstance(source, exp.Table):
            return self.column(source, wanted, depth + 1)
        parts = [p.name for p in source.parts]
        cte = _cte(source) if len(parts) == 1 else None
        if cte is not None:
            return self.column(cte, wanted, depth + 1)
        if not parts or not parts[-1] or _held(parts, self.placeholders):
            raise _Untraced  # a table function, or another view's table
        padded: list[str | None] = [None, None, *parts]
        return {(tuple(padded[-3:]), wanted)}

    def _expression(
        self, projection: Any, sources: dict[str, Any], depth: int
    ) -> set[tuple[Parts, str]]:
        """The table columns each column of a select's column reads."""
        from sqlglot import exp

        if projection.find(exp.Subquery, exp.Select) is not None:
            raise _Untraced  # a subquery's columns are its own
        found: set[tuple[Parts, str]] = set()
        for column in projection.find_all(exp.Column):
            if isinstance(column.this, exp.Star):
                raise _Untraced  # COUNT(t.*) and the like
            found |= self._from(_source(sources, column.table.lower()), column.name, depth)
        return found  # none for a constant, or a count of rows


def _source(sources: dict[str, Any], table: str | None) -> Any:
    """The source a column or a ``*`` names, or the one source when it names none."""
    if table:
        source = sources.get(table)
    else:
        source = next(iter(sources.values())) if len(sources) == 1 else None
    if source is None:
        raise _Untraced  # not one the select reads, one that cannot be read, or which is unknown
    return source


def _cte(table: Any) -> Any | None:
    """The query of the CTE a one-part table name refers to, if any: the nearest WITH that
    defines it, where a CTE sees only those before it unless the WITH is RECURSIVE."""
    from sqlglot import exp

    name = table.name.lower()
    node, parent = table, table.parent
    while parent is not None:
        ctes: list[Any] = []
        if isinstance(parent, exp.With):
            ctes = list(parent.expressions)
            if not parent.args.get("recursive"):
                ctes = ctes[: next(i for i, cte in enumerate(ctes) if cte is node)]
        elif isinstance(parent, exp.Query) and node is not parent.args.get("with_"):
            ctes = parent.ctes
        for cte in reversed(ctes):
            if cte.alias_or_name.lower() == name:
                if _renamed(cte):
                    raise _Untraced  # WITH b (x, y) AS names its columns anew
                return cte.this
        node, parent = parent, parent.parent
    return None


def _renamed(source: Any) -> bool:
    """Whether a table, a subquery or a CTE gives its columns names of its own."""
    alias = source.args.get("alias")
    return bool(alias is not None and alias.args.get("columns"))


class _Untraced(Exception):
    pass


def _sources(
    node: Any,
    wanted: str | None,
    memo: dict[tuple[int, str | None], set[tuple[Parts, str]]],
    placeholders: bool,
) -> set[tuple[Parts, str]]:
    """The table columns under a lineage node. ``wanted`` is the column a ``*`` below passes
    on. A column sqlglot cannot place, as an unqualified one over two tables, is untraced."""
    from sqlglot import exp

    # The pair itself: a hash of it could be another node's id, or another pair's hash (12.3)
    key = (id(node), wanted)
    if key in memo:
        return memo[key]
    name = _last_part(node.name)
    if not node.downstream:
        source = node.source
        if isinstance(source, exp.Table):
            column = wanted if name == "*" else name
            parts = [p.name for p in source.parts]
            unnamed = not parts or not parts[-1]  # a table function
            if column is None or column == "*" or unnamed or _held(parts, placeholders):
                raise _Untraced  # an unnamed column, or another view's table
            padded: list[str | None] = [None, None, *parts]
            found = {(tuple(padded[-3:]), column)}
        elif isinstance(source, exp.Placeholder) or node.expression.find(
            exp.Column, exp.Star, exp.Query
        ):
            raise _Untraced  # a column, or what a * or a query below passes on (LP-f9r)
        else:
            found = set()  # a constant, or a count of rows
    else:
        found = set()
        for child in node.downstream:
            found |= _sources(child, name if name != "*" else wanted, memo, placeholders)
    memo[key] = found
    return found


def _star_table(node: Any, placeholders: bool) -> Parts | None:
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
            if not parts or not parts[-1] or _held(parts, placeholders):
                return None  # a table function, or another view's table
            padded: list[str | None] = [None, None, *parts]
            tables.add(tuple(padded[-3:]))
        else:
            return None
    return next(iter(tables)) if len(tables) == 1 else None


def _held(parts: list[str], placeholders: bool) -> bool:
    """Whether a table's name has a placeholder that stops its columns being traced: any, unless
    ``placeholders`` keeps a name that is one placeholder alone."""
    if placeholders and len(parts) == 1 and PLACEHOLDER.fullmatch(parts[0]):
        return False
    return any(PLACEHOLDER.search(p) for p in parts)


def _last_part(name: str) -> str:
    """A lineage node's column: ``id`` of ``orders.id``."""
    return name.rsplit(".", 1)[-1].strip('"`[]')
