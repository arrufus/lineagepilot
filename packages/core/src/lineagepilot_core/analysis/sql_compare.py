"""Whether a changed model computes each of its columns as its baseline did (LP-85e).

Both sides are compiled SQL: the baseline manifest's, and what dbt compiled now. Each is parsed
in the adapter's dialect and compared once its names are folded as the dialect folds them and its
comments are gone. A table that is one of the node's dbt relations, an upstream node's or its
own (``{{ this }}``), is named by that node, since environments name the same relation
differently; any other table keeps its whole name, so a query that now reads another schema's
table has changed. Then:

- **The same query:** no column is computed differently.
- **Only what its selects output changed:** each select's columns are paired by name, and a
  column is computed differently when its expression is, or when it reads, through CTEs and
  subqueries, a column that is. The other columns are computed as before. This holds only while
  nothing that chooses the rows changed or reads a column that did: what each select reads, joins,
  filters, groups, orders and limits must be the same text, and none of it may read such a column.
  A select whose changed column could choose its rows is not narrowed: one with ``DISTINCT``, a
  ``GROUP BY`` or ``ORDER BY`` by position or ``ALL``, one in a set operation, one that changes
  between grouping and not, and a changed column with a subquery or a function that returns rows.
- **Anything else**, or SQL that cannot be read, may change every column: ``modified`` is None,
  and ``reason`` says why.

The comparison only reads the SQL. A model's settings, such as its materialization or its
``unique_key``, are compared by the review, which only narrows when they are the same.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from lineagepilot_core.graph.ids import RELATION_PREFIX
from lineagepilot_core.graph.model import EdgeKind, MetadataGraph
from lineagepilot_core.parsers.sql_lineage import MAX_SQL_CHARS, short_error

# Selects followed inside each other, for one column
MAX_DEPTH = 50


@dataclass(frozen=True)
class SqlComparison:
    same: bool  # the same query, names and layout aside
    # The output columns computed differently: none when ``same``; None when every one may be
    modified: tuple[str, ...] | None
    reason: str | None = None


class _Every(Exception):
    """Every column may be computed differently, for this reason."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class _Missing(_Every):
    """A select outputs no column of the name, and has no ``*`` it could come from."""


def compare_sql(
    before: str,
    after: str,
    dialect: str | None,
    columns: list[str],
    names_before: dict[str, str] | None = None,
    names_after: dict[str, str] | None = None,
    max_chars: int = MAX_SQL_CHARS,
) -> SqlComparison:
    """Compare a node's compiled SQL with its baseline's.

    Args:
        columns: the names the node outputs now, the same as the baseline's
        names_before, names_after: each relation the node reads or is, by its name folded to
            lower case (``database.schema.table``), with the node it is; on each side
    """
    from sqlglot import exp, parse_one

    for text in (before, after):
        if len(text) > max_chars:
            return _every(f"the compiled SQL is over the {max_chars:,} character limit")
    try:
        old = _normalized(parse_one(before, dialect=dialect), dialect, names_before or {})
        new = _normalized(parse_one(after, dialect=dialect), dialect, names_after or {})
        if not isinstance(old, exp.Query) or not isinstance(new, exp.Query):
            return _every("the compiled SQL is not a query")
        if _text(old, dialect) == _text(new, dialect):
            return SqlComparison(True, ())
        if _text(_skeleton(old), dialect) != _text(_skeleton(new), dialect):
            return _every("what it reads, joins, filters, groups or orders changed")
        return SqlComparison(False, _Columns(old, new).modified(columns))
    except _Every as e:
        return _every(e.reason)
    except Exception as e:  # sqlglot raises several types; hostile SQL can recurse deeply
        return _every(f"the compiled SQL cannot be compared: {short_error(e)}")


def relation_key(*parts: str | None) -> str:
    """A relation's name as ``compare_sql`` looks it up: its parts, folded to lower case."""
    return ".".join((p or "").strip('"`[]').lower() for p in parts)


def relation_names(graph: MetadataGraph, node_id: str) -> dict[str, str]:
    """The relations a node reads or is, by their names in two parts and in three, each with
    the node it is: of two that share a relation, as a source reads a model's table, the first
    by ID, on either side."""
    ids = {node_id} | {e.upstream for e in graph.in_edges(node_id, (EdgeKind.DEPENDS_ON,))}
    for found in list(ids):
        relation = graph.nodes[found].relation_id if found in graph.nodes else None
        if relation:
            ids |= {n.id for n in graph.logical_nodes_for(relation)}
    names: dict[str, str] = {}
    for found in sorted(ids):
        node = graph.nodes.get(found)
        if node is None or not node.relation_id:
            continue
        parts = node.relation_id.removeprefix(RELATION_PREFIX).split(".")
        for key in {relation_key(*parts[-3:]), relation_key(None, *parts[-2:])}:
            if len(parts) >= 2:
                names.setdefault(key, found)
    return names


def _every(reason: str) -> SqlComparison:
    return SqlComparison(False, None, reason)


def _normalized(tree: Any, dialect: str | None, names: dict[str, str]) -> Any:
    from sqlglot import exp
    from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

    for table in list(tree.find_all(exp.Table)):
        key = relation_key(table.catalog, table.db, table.name)
        if table.db and key in names:
            table.set("catalog", None)
            table.set("db", None)
            table.set("this", exp.to_identifier(f"lp_node_{names[key]}", quoted=True))
    tree = normalize_identifiers(tree, dialect=dialect)
    for node in tree.walk():
        node.comments = None
    return tree


def _text(tree: Any, dialect: str | None) -> str:
    return str(tree.sql(dialect=dialect, comments=False))


def _skeleton(tree: Any) -> Any:
    """The query with each select's output taken out: what chooses its rows."""
    from sqlglot import exp

    skeleton = tree.copy()
    for select in list(skeleton.find_all(exp.Select)):
        select.set("expressions", [exp.Literal.number(0)])
    return skeleton


class _Columns:
    """The output columns computed differently, when only what the selects output changed."""

    def __init__(self, old: Any, new: Any) -> None:
        from sqlglot import exp
        from sqlglot.optimizer.scope import build_scope

        # Each select's columns that changed, by the select in the new query
        self.changed: dict[int, set[str]] = {}
        old_selects = list(old.find_all(exp.Select))
        new_selects = list(new.find_all(exp.Select))
        if len(old_selects) != len(new_selects):  # pragma: no cover - the skeletons are the same
            raise _Every("its selects changed")
        for before, after in zip(old_selects, new_selects, strict=True):
            changed = _changed(before, after)
            if changed:
                if _aggregates(before) != _aggregates(after):
                    raise _Every("a select changed between grouping its rows and not")
                _check(before, changed)
                _check(after, changed)
                self.changed[id(after)] = changed
        root = build_scope(new)
        if root is None:
            raise _Every("its scopes cannot be read")
        self.root = root
        self.scopes = list(root.traverse())
        self.memo: dict[tuple[int, str], bool] = {}

    def modified(self, columns: list[str]) -> tuple[str, ...]:
        from sqlglot import exp
        from sqlglot.optimizer.scope import ScopeType

        if not isinstance(self.root.expression, exp.Select):
            raise _Every("it ends in a set operation")
        for scope in self.scopes:
            if scope.scope_type is ScopeType.UDTF or (
                isinstance(scope.expression, exp.Select) and scope.expression.args.get("laterals")
            ):
                raise _Every("a table function or a lateral view reads it")
            if not isinstance(scope.expression, exp.Select):
                continue  # a set operation, whose own selects are scopes too
            outputs = (p.alias_or_name for p in _named(scope.expression))
            if scope.scope_type is ScopeType.SUBQUERY or _by_outputs(scope.expression):
                if any(self._derives(scope, name, 0) for name in outputs):
                    raise _Every(
                        "a subquery, a DISTINCT, a set operation or a grouping by position "
                        "reads a column computed differently"
                    )
            for column in _choosing(scope.expression):
                if self._column(scope, column, 0):
                    raise _Every(
                        "a filter, a join or a grouping reads a column computed differently"
                    )
            self._joins(scope)
            for projection in _named(scope.expression):
                if projection.find(*_rows()) is not None:
                    if self._derives(scope, projection.alias_or_name, 0):
                        raise _Every(
                            "a function that returns rows reads a column computed differently"
                        )
        return tuple(c for c in columns if self._derives(self.root, c, 0))

    def _joins(self, scope: Any) -> None:
        """Refuse a join whose columns, named only by name, a source computes differently."""
        from sqlglot import exp

        for join in scope.expression.args.get("joins") or []:
            if (join.args.get("method") or "").upper() == "NATURAL":
                raise _Every("a NATURAL join's columns are not named")
            for name in join.args.get("using") or []:
                for source in scope.sources.values():
                    if not isinstance(source, exp.Table) and self._derives(source, name.name, 1):
                        raise _Every("a join's USING reads a column computed differently")

    def _derives(self, scope: Any, name: str, depth: int) -> bool:
        """Whether the select of ``scope`` computes its column ``name`` differently."""
        from sqlglot import exp

        if depth > MAX_DEPTH:
            raise _Every(f"its selects nest deeper than {MAX_DEPTH}")
        select = scope.expression
        if not isinstance(select, exp.Select):
            raise _Every("a set operation's columns are read")
        key = (id(select), name.lower())
        if key in self.memo:
            return self.memo[key]
        found = self._derived(scope, select, name, depth)
        self.memo[key] = found
        return found

    def _derived(self, scope: Any, select: Any, name: str, depth: int) -> bool:
        from sqlglot import exp

        if name.lower() in {n.lower() for n in self.changed.get(id(select), ())}:
            return True
        stars = []
        for projection in select.expressions:
            star = projection.this if isinstance(projection, exp.Column) else projection
            if isinstance(star, exp.Star):
                stars.append(projection)
            elif projection.alias_or_name.lower() == name.lower():
                if projection.find(exp.Subquery, exp.Select) is not None:
                    raise _Every("a column with a subquery is read")
                return any(self._column(scope, c, depth) for c in projection.find_all(exp.Column))
        if not stars:
            raise _Missing(f"which of its sources {name} comes from is not known")
        if len(stars) > 1:
            raise _Every(f"which of its sources {name} comes from is not known")
        [star] = stars
        table = star.table if isinstance(star, exp.Column) else None
        return self._from(scope, table, name, depth)

    def _column(self, scope: Any, column: Any, depth: int) -> bool:
        from sqlglot import exp

        if isinstance(column.this, exp.Star):
            raise _Every("a source's columns are read whole, as COUNT(t.*) does")
        if column.table or not isinstance(scope.expression, exp.Select):
            return self._from(scope, column.table, column.name, depth)
        # A name may be an output of the same select, as Snowflake, Databricks and DuckDB allow:
        # then it reads that output, or a source's column of the name if there is one
        lateral = [
            p
            for p in _named(scope.expression)
            if isinstance(p, exp.Alias)
            and p.alias.lower() == column.name.lower()
            and not any(c is column for c in p.find_all(exp.Column))
        ]
        if not lateral:
            return self._from(scope, None, column.name, depth)
        if self._derives(scope, column.name, depth + 1):
            return True
        try:
            return self._from(scope, None, column.name, depth)
        except _Missing:
            return False  # no source has it: it is the output's

    def _from(self, scope: Any, table: str | None, name: str, depth: int) -> bool:
        """Whether a source of ``scope`` computes its column ``name`` differently: a table
        never does."""
        from sqlglot import exp

        sources = scope.sources
        if table:
            source = sources.get(table)
        else:
            source = next(iter(sources.values())) if len(sources) == 1 else None
        if source is None:
            raise _Every("which of a select's sources a column comes from is not known")
        if isinstance(source, exp.Table):
            return False
        return self._derives(source, name, depth + 1)


def _named(select: Any) -> list[Any]:
    from sqlglot import exp

    return [p for p in select.expressions if not isinstance(p, exp.Star)]


def _changed(before: Any, after: Any) -> set[str]:
    """The names whose expression differs between two selects in the same place."""
    old, old_stars = _outputs(before)
    new, new_stars = _outputs(after)
    if old_stars != new_stars:
        raise _Every("what a * selects changed")
    return {name for name in old.keys() | new.keys() if old.get(name) != new.get(name)}


def _outputs(select: Any) -> tuple[dict[str, str], list[str]]:
    from sqlglot import exp

    outputs: dict[str, str] = {}
    stars: list[str] = []
    for projection in select.expressions:
        star = projection.this if isinstance(projection, exp.Column) else projection
        if isinstance(star, exp.Star):
            stars.append(projection.sql(comments=False))
            continue
        name = projection.alias_or_name.lower()
        if not name or name in outputs:
            raise _Every("a select names a column twice, or not at all")
        outputs[name] = projection.unalias().sql(comments=False)
    return outputs, stars


def _by_outputs(select: Any) -> bool:
    """Whether what a select outputs chooses its rows: ``DISTINCT``, a set operation, or a
    ``GROUP BY`` or ``ORDER BY`` by position or ``ALL``."""
    from sqlglot import exp

    if select.args.get("distinct") or isinstance(select.parent, exp.SetOperation):
        return True
    group = select.args.get("group")
    order = select.args.get("order")
    by_position = [
        e
        for clause in (group, order)
        if clause is not None
        for e in clause.expressions
        if isinstance(e.this if isinstance(e, exp.Ordered) else e, exp.Literal)
    ]
    return bool(by_position) or (group is not None and bool(group.args.get("all")))


def _check(select: Any, changed: set[str]) -> None:
    """Refuse a select whose changed columns could choose its rows."""
    from sqlglot import exp

    if _by_outputs(select):
        raise _Every(
            "a column changed of a select whose output chooses its rows: a DISTINCT, a set "
            "operation, or a grouping or an order by position"
        )
    for projection in select.expressions:
        if projection.alias_or_name.lower() not in changed:
            continue
        if projection.find(exp.Subquery, exp.Select) is not None:
            raise _Every("a changed column has a subquery")
        if projection.find(*_rows()) is not None:
            raise _Every("a changed column returns rows")
    unqualified = {c.name.lower() for c in _choosing(select) if not c.table}
    if unqualified & changed:
        raise _Every("a filter or a grouping names a changed column by its alias")


def _rows() -> tuple[type, ...]:
    """The functions that return rows in a select's output."""
    from sqlglot import exp

    names = ("Explode", "Posexplode", "Unnest", "Inline", "ExplodingGenerateSeries")
    return tuple(getattr(exp, n) for n in names if hasattr(exp, n))


def _aggregates(select: Any) -> bool:
    from sqlglot import exp

    if select.args.get("group") is not None:
        return True
    for projection in select.expressions:
        for found in projection.find_all(exp.AggFunc):
            if found.find_ancestor(exp.Window) is None:
                return True
    return False


def _choosing(select: Any) -> list[Any]:
    """The columns of a select but those it outputs, and those of its order unless it limits
    its rows: what chooses its rows, such as its joins, filters and groups, or what an output
    reads through a clause, as a named ``WINDOW``. Not those of a query inside it."""
    from sqlglot import exp

    skipped = list(select.expressions)
    if select.args.get("limit") is None and select.args.get("offset") is None:
        skipped.append(select.args.get("order"))
    outputs = {id(c) for e in skipped if e is not None for c in e.find_all(exp.Column)}
    return [
        column
        for column in select.find_all(exp.Column)
        if id(column) not in outputs and column.find_ancestor(exp.Select) is select
    ]
