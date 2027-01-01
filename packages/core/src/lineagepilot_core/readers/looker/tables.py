"""What each view's table is, as names (task 9.3).

It runs in the reader's child process, after ``structure`` has resolved each view as each model
sees it. The linker matches the names to dbt's relations (``readers.common.references``). A view
reads, as Looker does:

- **``sql_table_name``**: a table, its name parsed by sqlglot in the scan's dialect;
- **else ``derived_table: sql:``**: whatever its SQL reads, through sqlglot, except its own CTEs.
  Persistent derived tables are read as the SQL they persist;
- **else ``derived_table: explore_source:``**, a native derived table (D-g): the views whose
  fields its columns name, through the explore's joins. A column with no ``field:`` names the
  explore's own field of that name. Which of those fields each column reads is task 9.4's;
- **else the table named like the view.** Looker's reference says a view with neither reads the
  table of its own name, and that this is common (the owner's decision, 28 November 2026).

``${view.SQL_TABLE_NAME}`` in either is the other view's table, so the view reads that view. A
derived table's column from it is that view's table's column, ``[view, column]``, which the linker
follows through the other view's own table (LP-vyq).

**The dialect** is ``lineagePilot.looker.sqlDialect`` if it is set, else the dbt manifest's
``metadata.adapter_type``, because the Looker connection's dialect is not in the files.

**Unknowns**, about the view, each at the line that causes it:

- SQL that sqlglot cannot parse, or that is not a query, is ``sql``;
- a table named by a ``${…}`` that is not another view's ``SQL_TABLE_NAME``, an
  ``explore_source`` whose explore or view the reader cannot find, a view with both
  ``sql_table_name`` and ``derived_table`` (Looker rejects it), and a derived table with neither
  ``sql`` nor ``explore_source`` (``sql_create`` and ``create_process`` are not read), are
  ``not_literal``;
- over ``MAX_SQL_TOTAL`` characters of SQL in one read is ``limit``.

A value with Liquid or with a constant that is not literal is already an unknown (``structure``),
and its table is not known. One exception, by the owner's decision of 28 November 2026: Liquid
that stands for whole leading parts of a ``sql_table_name``, as in
``{{ _user_attributes['schema'] }}.orders``, leaves the rest of the name, which is read as a
partial name (``prefix``). The same holds where Liquid is only some of a leading part, as in
``{{ db }}.{{ dataset }}_ARTIFACTS.MODEL_DAGS_DIM``, and where the only Liquid in a derived table's
SQL is in its tables' leading parts, as in ``FROM {{ db }}.metadata_vw`` (LP-idv). The Liquid is
still an unknown, as ``structure`` reports it, since the rest of the name may be any relation's.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Iterable
from typing import Any

from lineagepilot_core.parsers.sql_lineage import short_error
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.placeholders import REF, REF_MARK, as_written, stands_for
from lineagepilot_core.readers.common.sql_columns import trace_columns
from lineagepilot_core.readers.looker import liquid
from lineagepilot_core.readers.looker.ids import explore_id, view_id

# SQL parsed in one read, in characters: sqlglot reads about 0.7 MB a second, and the child
# process has 120 seconds
MAX_SQL_TOTAL = 16 * 1024 * 1024
# Derived-table SQL whose columns are traced in one read (task 9.4): tracing costs more than
# parsing. Past it, fields that read a derived table's columns read the table whole
MAX_TRACED_TOTAL = 8 * 1024 * 1024
# Placeholders for what sqlglot cannot read: a ${…} reference, and a Liquid tag
_LIQUID = "lp_liquid_{}"

_LIQUID_MARK = re.compile(r"lp_liquid_\d+", re.IGNORECASE)
_REFERENCE = re.compile(r"\$\{([^{}]*)\}")
_SQL_TABLE_NAME = re.compile(r"\s*([A-Za-z_]\w*)\.SQL_TABLE_NAME\s*")

Unknown = Callable[[UnknownCategory, str, str, int, str | None], None]


class Tables:
    """Reads each view's table, and reports what it cannot read through ``unknown``."""

    def __init__(
        self,
        dialect: str | None,
        unknown: Unknown,
        views: Iterable[dict[str, Any]],
        explores: Iterable[dict[str, Any]],
    ) -> None:
        self.dialect = dialect
        self.unknown = unknown
        self.parsed = 0
        self.traced = 0
        self.names = {v["name"] for v in views}
        self.explores: defaultdict[str, list[dict[str, Any]]] = defaultdict(list)
        for explore in explores:
            if explore["model"] is not None:
                self.explores[explore["name"]].append(explore)

    def read(self, view: dict[str, Any]) -> None:
        """Add the view's ``table``: ``reads``, the names of the tables it reads, each
        ``[database, schema, table]``; ``views``, the views it reads; and ``unknown``, whether
        some of what it reads cannot be known. A view that must be extended reads nothing of its
        own: the views that extend it carry its table."""
        if view["extension_required"]:
            return
        self.view = view
        self.subject = view_id(view["name"])
        self.out: dict[str, Any] = {"reads": [], "views": [], "unknown": False}
        view["table"] = self.out
        table, derived = view.get("sql_table_name"), view.get("derived_table")
        if table is not None and derived is not None:
            self._not_known(
                UnknownCategory.NOT_LITERAL,
                "the view has both sql_table_name and derived_table, which Looker rejects",
                table["file"],
                table["line"],
            )
        elif table is not None:
            self._table_name(table)
        elif derived is not None:
            self._derived(derived)
        else:
            # Looker's default: the table named like the view
            self.out["reads"].append(
                {
                    "parts": [None, None, view["name"]],
                    "file": view["file"],
                    "line": view["line"],
                    "how": "default",
                }
            )

    def read_explore(self, explore: dict[str, Any]) -> None:
        """An explore's own ``sql_table_name``, which its base view reads in it instead of its own
        table (task 9.4): its ``table``, as a view's."""
        value = explore.get("sql_table_name")
        if value is None or explore["model"] is None or explore["extension_required"]:
            return
        self.view = {"models": [explore["model"]]}
        self.subject = explore_id(explore["model"], explore["name"])
        self.out = {"reads": [], "views": [], "unknown": False}
        explore["table"] = self.out
        self._table_name(value)

    # The three ways

    def _table_name(self, value: dict[str, Any]) -> None:
        if value.get("unread"):
            self.out["unknown"] = True
            return
        if value.get("liquid"):
            rest = self._liquid_prefix(value["text"])
            if rest is None:
                self.out["unknown"] = True
            else:
                self._record(rest, value["file"], value["line"], "sql_table_name", prefix=True)
            return
        if not value["text"].strip():
            self._not_known(
                UnknownCategory.NOT_LITERAL, "sql_table_name is empty", value["file"], value["line"]
            )
            return
        self._sql(f"SELECT * FROM {value['text']}", value, "sql_table_name")

    def _derived(self, derived: dict[str, Any]) -> None:
        sql, source = derived.get("sql"), derived.get("explore_source")
        if sql is not None:
            if sql.get("unread"):
                self.out["unknown"] = True
            else:
                self._sql(sql["text"], sql, "derived_table", liquid=bool(sql.get("liquid")))
        elif source is not None:
            self._explore_source(source)
        else:
            self._not_known(
                UnknownCategory.NOT_LITERAL,
                "its derived_table has neither sql nor explore_source; sql_create and "
                "create_process are not read",
                derived["file"],
                derived["line"],
            )

    def _explore_source(self, source: dict[str, Any]) -> None:
        """A native derived table reads the views of its explore that its columns name."""
        name = source["explore"]
        models = set(self.view["models"])
        # A view in no model is read against every model's explore of that name
        explores = [
            e for e in self.explores.get(name or "", []) if not models or e["model"] in models
        ]
        if not explores:
            where = "no model of this view has" if models else "no model has"
            self._not_known(
                UnknownCategory.NOT_LITERAL,
                f"explore_source names the explore {name!r}, which {where}",
                source["file"],
                source["line"],
            )
            return
        found: dict[str, tuple[str, int]] = {}
        # Each column's explore field, for the fields that read it (task 9.4): None if not known
        columns: dict[str, list[list[str]] | None] = {}
        self.out["ndt"] = columns
        for column in source["columns"]:
            field = column.get("field")
            columns[column["name"]] = None
            if field is not None and (field.get("liquid") or field.get("unread")):
                self.out["unknown"] = True
                continue
            text = field["text"].strip() if field is not None else f"{name}.{column['name']}"
            alias = text.partition(".")[0]
            views = [v for e in explores if (v := view_of(e, alias)) is not None]
            if not views:
                self._not_known(
                    UnknownCategory.NOT_LITERAL,
                    f"the column {column['name']} reads {text!r}, and the explore {name!r} has no "
                    f"view {alias!r}",
                    column["file"],
                    column["line"],
                )
                continue
            for view in views:
                found.setdefault(view, (column["file"], column["line"]))
            read = text.partition(".")[2].strip()
            columns[column["name"]] = (
                [[view, read] for view in dict.fromkeys(views)] if read else None
            )
        for derived in source["derived_columns"]:
            columns[derived["name"]] = self._derived_column(derived, columns)
        for view, (file, line) in found.items():
            self.out["views"].append(
                {"name": view, "file": file, "line": line, "how": "explore_source"}
            )

    def _derived_column(
        self, derived: dict[str, Any], columns: dict[str, list[list[str]] | None]
    ) -> list[list[str]] | None:
        """What a native derived table's derived column reads: the fields of the columns its SQL
        names, or None if that is not known."""
        sql = derived.get("sql")
        if sql is None or sql.get("liquid") or sql.get("unread"):
            return None
        from sqlglot import exp, parse_one

        if not self._within(sql["text"]):
            return None
        try:
            tree = parse_one(sql["text"], read=self.dialect)
        except Exception:  # an untraced column: the fields that read it read the table whole
            return None
        if tree is None or tree.find(exp.Query) is not None:
            return None
        reads: list[list[str]] = []
        for column in tree.find_all(exp.Column):
            found = columns.get(column.name)
            if found is None:
                return None
            reads += found
        return list({tuple(r): r for r in reads}.values())

    # SQL

    def _sql(self, text: str, value: dict[str, Any], how: str, liquid: bool = False) -> None:
        """The tables ``text`` reads, after its ``${…}`` references are set aside. With
        ``liquid``, the text has Liquid, which ``structure`` has said: the tables are read only if
        it is all in their leading parts, and then as partial names (LP-idv)."""
        file, line = value["file"], value["line"]
        if self.parsed + len(text) > MAX_SQL_TOTAL:
            self._not_known(
                UnknownCategory.LIMIT,
                f"{how}: the workspace has over {MAX_SQL_TOTAL // 2**20} MB of SQL in its views, "
                "and this was not parsed",
                file,
                line,
            )
            return
        self.parsed += len(text)
        references: list[str] = []

        def placeholder(found: re.Match[str]) -> str:
            references.append(found.group(1))
            return REF.format(len(references) - 1)

        sql = _REFERENCE.sub(placeholder, _marked(text) if liquid else text)
        from sqlglot import exp, parse

        try:
            trees = [t for t in parse(sql, read=self.dialect) if t is not None]
        except Exception as error:  # sqlglot raises several types; hostile SQL recurses deeply
            if liquid:  # most likely the Liquid, which is said already
                self.out["unknown"] = True
                return
            self._not_known(
                UnknownCategory.SQL,
                f"{how}: the SQL cannot be parsed: {short_error(error)}",
                file,
                line + _error_line(error),
            )
            return
        if not trees:
            self._not_known(UnknownCategory.SQL, f"{how}: the SQL is empty", file, line)
            return
        # A view's table is what a query returns: a table's name, or a derived table's SELECT
        if how == "sql_table_name" and len(trees) > 1:
            self._not_known(UnknownCategory.SQL, f"{how}: it is not one table's name", file, line)
            return
        if not all(isinstance(tree, exp.Query) for tree in trees):
            if liquid:
                self.out["unknown"] = True
                return
            self._not_known(UnknownCategory.SQL, f"{how}: the SQL is not a query", file, line)
            return
        partial: set[int] = set()  # the tables whose leading parts were Liquid
        if liquid:
            found = _liquid_qualifiers(trees, sql.count("lp_liquid_"))
            if found is None:
                self.out["unknown"] = True
                return
            partial = found
        for tree in trees:
            ctes = {c.alias_or_name.lower() for c in tree.find_all(exp.CTE)}
            for table in tree.find_all(exp.Table):
                parts = [p.name for p in table.parts]
                if not parts or not parts[-1]:
                    continue  # a table function, such as generate_series, names no table
                if len(parts) == 1 and parts[0].lower() in ctes and id(table) not in partial:
                    continue
                self._read(parts, references, file, line, how, prefix=id(table) in partial)
        if how == "derived_table" and len(trees) == 1:
            self.out["columns"] = self._columns(trees[0], len(text), references)

    def _columns(self, tree: Any, size: int, references: list[str]) -> dict[str, Any] | None:
        """Each output column of a derived table, with the table columns it comes from
        (``sql_columns.trace_columns``), within the read's budget for tracing (task 9.4). One
        from another view's table, ``${view.SQL_TABLE_NAME}``, is ``[view, column]``."""
        if self.traced + size > MAX_TRACED_TOTAL:
            return None
        self.traced += size
        traced = trace_columns(tree, self.dialect, placeholders=True)
        if traced is None:
            return None
        out: dict[str, Any] = {}
        for name, reads in traced.items():
            if name == "*":
                out[name] = self._of_view(reads, references)
                if out[name] is None:
                    return None  # the one table it passes on is not known
                continue
            if reads is None:
                out[name] = None
                continue
            pairs: list[Any] | None = []
            for parts, column in reads:
                table = self._of_view(parts, references)
                if table is None:
                    pairs = None  # a column of a table that is not known
                    break
                pairs.append([table, column])
            out[name] = pairs
        return out

    def _of_view(self, parts: list[str | None], references: list[str]) -> Any:
        """A traced table: its parts, the view whose table a placeholder names, or None for
        another reference."""
        placed = stands_for(parts[2] or "", references) if parts[:2] == [None, None] else None
        if placed is None:
            return None if any(REF_MARK.search(p or "") for p in parts) else parts
        other = _SQL_TABLE_NAME.fullmatch(placed)
        if other is None or other.group(1) not in self.names:
            return None
        return other.group(1)

    def _read(
        self,
        parts: list[str],
        references: list[str],
        file: str,
        line: int,
        how: str,
        prefix: bool = False,
    ) -> None:
        placed = stands_for(parts[0], references) if len(parts) == 1 else None
        if placed is not None:
            other = _SQL_TABLE_NAME.fullmatch(placed)
            if other is not None:
                self._view(other.group(1), file, line, how)
                return
        if any(REF_MARK.search(p) for p in parts):
            shown = ".".join(REF_MARK.sub(lambda m: as_written(m, references), p) for p in parts)
            self._not_known(
                UnknownCategory.NOT_LITERAL, f"{how}: a table is named by {shown}", file, line
            )
            return
        self._record(parts, file, line, how, prefix=prefix)

    def _record(
        self, parts: list[str], file: str, line: int, how: str, prefix: bool = False
    ) -> None:
        padded: list[str | None] = [None, None, *parts]
        record: dict[str, Any] = {"parts": padded[-3:], "file": file, "line": line, "how": how}
        if prefix:
            record["prefix"] = True
        self.out["reads"].append(record)

    def _view(self, name: str, file: str, line: int, how: str) -> None:
        if name not in self.names:
            self._not_known(
                UnknownCategory.NOT_LITERAL,
                f"{how}: ${{{name}.SQL_TABLE_NAME}} names a view the reader did not find",
                file,
                line,
            )
            return
        self.out["views"].append({"name": name, "file": file, "line": line, "how": how})

    def _within(self, text: str) -> bool:
        """Whether ``text`` may be parsed too, within ``MAX_SQL_TOTAL``: past it, a derived
        column and a name with Liquid are not known, which needs no unknown of its own
        (LP-257.3.2)."""
        if self.parsed + len(text) > MAX_SQL_TOTAL:
            return False
        self.parsed += len(text)
        return True

    def _liquid_prefix(self, text: str) -> list[str] | None:
        """The parts of a table name after the leading parts with Liquid in them: ``orders`` in
        ``{{ x }}.orders`` or ``{{ x }}_raw.orders``. None if the Liquid is anywhere else, or is
        in the table's own name."""
        from sqlglot import exp, parse

        if not self._within(text):
            return None
        try:
            trees = [t for t in parse(f"SELECT * FROM {_marked(text)}", read=self.dialect) if t]
        except Exception:  # Liquid anywhere else: the unknown says so already
            return None
        tables = [t for tree in trees for t in tree.find_all(exp.Table)]
        if len(trees) != 1 or len(tables) != 1 or trees[0].find(exp.Subquery) is not None:
            return None
        parts = [p.name for p in tables[0].parts]
        rest = _after_liquid(parts)
        if rest is None or len(rest) == len(parts):
            return None
        return rest

    def _not_known(self, category: UnknownCategory, reason: str, file: str, line: int) -> None:
        self.out["unknown"] = True
        self.unknown(category, reason, file, line, self.subject)


def _marked(text: str) -> str:
    """``text`` with each Liquid tag in it a placeholder that sqlglot reads as a name."""
    out: list[str] = []
    pos = 0
    for i, tag in enumerate(liquid.tags(text)):
        out += [text[pos : tag.start], _LIQUID.format(i)]
        pos = tag.end
    out.append(text[pos:])
    return "".join(out)


def _after_liquid(parts: list[str]) -> list[str] | None:
    """A table name's parts after its leading parts with Liquid in them; None if Liquid is in
    its own name, or in a part after one without."""
    leading = 0
    while leading < len(parts) and _LIQUID_MARK.search(parts[leading]):
        leading += 1
    rest = parts[leading:]
    if not rest or any(_LIQUID_MARK.search(p) for p in rest):
        return None
    return rest


def _liquid_qualifiers(trees: list[Any], marks: int) -> set[int] | None:
    """Where every one of the ``marks`` Liquid placeholders in ``trees`` is in a table's leading
    parts, those parts taken out of the trees, and the tables they were in, by ``id``; else None,
    as the Liquid may change what the SQL reads."""
    from sqlglot import exp

    found: dict[int, tuple[Any, int]] = {}  # each table, and how many leading parts to take out
    seen = 0
    for tree in trees:
        for table in tree.find_all(exp.Table):
            parts = [p.name for p in table.parts]
            if not any(_LIQUID_MARK.search(p) for p in parts):
                continue
            rest = _after_liquid(parts)
            if rest is None or len(table.parts) > 3:
                return None
            leading = len(parts) - len(rest)
            seen += sum(len(_LIQUID_MARK.findall(p)) for p in parts[:leading])
            found[id(table)] = (table, leading)
    if seen != marks:
        return None  # Liquid elsewhere: in a column, a value, a condition
    for table, leading in found.values():
        for key in ("catalog", "db")[3 - len(table.parts) :][:leading]:
            table.set(key, None)
    return set(found)


def view_of(explore: dict[str, Any], alias: str) -> str | None:
    """The view an explore's field prefix names: the base view's, or a join's. The base view's
    fields are named by its ``view_name`` when the explore sets one, as a dashboard on
    ``explore: headcount { view_name: fct_headcount_daily }`` names ``fct_headcount_daily.x``
    (LP-v8n); the explore's own name is taken too, as it was before."""
    view_name = _text(explore.get("view_name"))
    if alias == explore["name"] or (view_name is not None and alias == view_name):
        return _text(explore.get("from")) or view_name or explore["name"]
    for join in explore["joins"]:
        if join["name"] == alias:
            return _text(join.get("from")) or join["name"]
    return None


def _text(value: dict[str, Any] | None) -> str | None:
    if value is None or value.get("liquid") or value.get("unread"):
        return None
    return value["text"].strip() or None


def _error_line(error: Exception) -> int:
    """The line in the SQL that sqlglot stopped at, from 0, when it says."""
    errors = getattr(error, "errors", None)
    if isinstance(errors, list) and errors and isinstance(errors[0], dict):
        found = errors[0].get("line")
        if isinstance(found, int) and found > 0:
            return found - 1
    return 0
