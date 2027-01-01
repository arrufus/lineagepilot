"""What each field of a view reads (task 9.4), in the reader's child process.

A field is a dimension, a dimension group, a measure, a filter or a parameter. Its SQL (``sql``,
or ``sql_start`` and ``sql_end`` for a duration, ``sql_latitude`` and ``sql_longitude`` for a
location, ``sql_distinct_key`` for a measure) reads, as Looker's reference has it:

- **columns of its view's table**: ``${TABLE}.<column>``, or a bare column, or one qualified by
  the view's own name, which is the table's alias in Looker's SQL;
- **other fields**: ``${field}`` in its own view and ``${view.field}`` in another; a measure's
  ``filters`` name fields of its view too, in either form (``structure._filtered``).

A ``case:`` dimension's SQL is the ``sql`` of each of its ``when:`` conditions, which Looker builds
its ``CASE`` from (LP-qezc). With no SQL, a dimension other than a ``case:`` one, a dimension
group, and a measure other than ``type: count`` read the column named like the field, as Looker's
reference says. A parameter, a filter and a count read nothing of their own. The linker matches
the columns to dbt's through the view's table, and the fields by name: a dimension group is one
field, which its timeframes, such as ``created_date``, name (``group_of``).

**What cannot be read** is an unknown about the field, at its line, and the field reads its
view's tables whole (the owner's decision, 29 November 2026): SQL that sqlglot cannot parse, or
that holds a subquery, is ``sql``; a column qualified by another table's alias is ``not_literal``.
Liquid and constants that are not literal are unknowns already (``structure``). Past
``MAX_SQL_TOTAL`` characters of fields' SQL in one read, the rest is not parsed, which is ``limit``
(LP-257.3.2).

Most fields are one reference, ``${TABLE}.x`` or ``${x}``, and are read without sqlglot.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from lineagepilot_core.parsers.sql_lineage import short_error
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.placeholders import REF, stands_for
from lineagepilot_core.readers.looker.ids import field_id

SQL_KEYS = ("sql", "sql_start", "sql_end", "sql_latitude", "sql_longitude", "sql_distinct_key")
# Fields that read nothing without SQL of their own
_NO_DEFAULT = frozenset({"parameter", "filter"})
_COUNT = "count"
_CASE, _WHEN = "case", "when"
# Looker's timeframes, and the intervals of a duration, from its reference (26 November 2026)
TIMEFRAMES = frozenset(
    {
        "raw",
        "yesno",
        "time",
        "time_of_day",
        "hour",
        "hour_of_day",
        "minute",
        "second",
        "millisecond",
        "microsecond",
        "date",
        "week",
        "day_of_week",
        "day_of_week_index",
        "month",
        "month_num",
        "fiscal_month_num",
        "month_name",
        "day_of_month",
        "quarter",
        "fiscal_quarter",
        "quarter_of_year",
        "fiscal_quarter_of_year",
        "year",
        "fiscal_year",
        "day_of_year",
        "week_of_year",
    }
)
# hourX, minuteX and millisecondX: hour2, minute15, millisecond250
_NUMBERED = re.compile(r"(hour|minute|millisecond)\d+")
INTERVALS = ("day", "hour", "minute", "month", "quarter", "second", "week", "year")

_TABLE_COLUMN = re.compile(r"\s*\$\{TABLE\}\.(\w+)\s*")
_ONE_REFERENCE = re.compile(r"\s*\$\{(\w+)(?:\.(\w+))?\}\s*")
_BARE = re.compile(r"\s*([A-Za-z_]\w*)\s*")
_REFERENCE = re.compile(r"\$\{([^{}]*)\}")
_FIELD_REF = re.compile(r"\s*(\w+)(?:\.(\w+))?\s*")
_TABLE_ALIAS = "lp_table"

# Words a bare reference can be that are not a column
_NOT_COLUMNS = frozenset({"null", "true", "false", "current_date", "current_timestamp"})

# Fields' SQL parsed in one read, in characters: sqlglot reads about 0.7 MB a second, and the
# child process has 120 seconds, which the views' tables share (``tables.MAX_SQL_TOTAL``)
MAX_SQL_TOTAL = 8 * 1024 * 1024

Unknown = Callable[[UnknownCategory, str, str, int, str | None], None]


class Fields:
    """Reads every field of the views, and reports what it cannot read through ``unknown``."""

    def __init__(self, dialect: str | None, unknown: Unknown) -> None:
        self.dialect = dialect
        self.unknown = unknown
        self.parsed = 0

    def read(self, view: dict[str, Any]) -> None:
        """Add each field's ``reads``: ``columns`` of its view's table, ``fields`` it names as
        ``[view or None, field]``, and ``unknown`` if some of it cannot be read. A view that must
        be extended is not read: the views that extend it have its fields."""
        if view["extension_required"]:
            return
        for field in view["fields"]:
            field["reads"] = self._field(view["name"], field)

    def _field(self, view: str, field: dict[str, Any]) -> dict[str, Any]:
        reads = _Reads()
        values = [(key, field[key]) for key in SQL_KEYS if key in field]
        values += [(_WHEN, value) for value in field.get(_CASE, ())]
        if not values and _reads_its_name(field):
            reads.columns.append(field["name"])
            reads.default = True
        for key, value in values:
            if value.get("liquid") or value.get("unread"):
                reads.unknown = True  # said already, at its line
            else:
                self._value(view, field, key, value, reads)
        for name in field.get("filters", ()):
            reads.fields.append([None, name])
        return reads.to_json()

    def _value(
        self, view: str, field: dict[str, Any], key: str, value: dict[str, Any], reads: _Reads
    ) -> None:
        text = value["text"]
        if found := _TABLE_COLUMN.fullmatch(text):
            reads.columns.append(found.group(1))
            return
        if found := _ONE_REFERENCE.fullmatch(text):
            self._reference(found.group(1), found.group(2), reads)
            return
        if (found := _BARE.fullmatch(text)) and found.group(1).lower() not in _NOT_COLUMNS:
            reads.columns.append(found.group(1))
            return
        self._sql(view, field, key, value, reads)

    def _reference(self, first: str, second: str | None, reads: _Reads) -> None:
        if second is None:
            reads.fields.append([None, first])
        elif second == "SQL_TABLE_NAME":
            reads.unknown = True  # a whole table, only in a subquery
        else:
            reads.fields.append([first, second])

    def _sql(
        self, view: str, field: dict[str, Any], key: str, value: dict[str, Any], reads: _Reads
    ) -> None:
        """SQL that is more than one reference, through sqlglot."""
        references: list[str] = []

        def placeholder(found: re.Match[str]) -> str:
            inner = found.group(1).strip()
            if inner == "TABLE":
                return _TABLE_ALIAS
            references.append(inner)
            return REF.format(len(references) - 1)

        subject = field_id(view, field["name"])
        if self.parsed + len(value["text"]) > MAX_SQL_TOTAL:
            reads.unknown = True
            self.unknown(
                UnknownCategory.LIMIT,
                f"{key}: the workspace has over {MAX_SQL_TOTAL // 2**20} MB of SQL in its fields, "
                "and this was not parsed",
                value["file"],
                value["line"],
                subject,
            )
            return
        self.parsed += len(value["text"])
        sql = _REFERENCE.sub(placeholder, value["text"])
        from sqlglot import exp, parse_one

        try:
            tree = parse_one(sql, read=self.dialect)
        except Exception as error:  # sqlglot raises several types; hostile SQL recurses deeply
            reads.unknown = True
            self.unknown(
                UnknownCategory.SQL,
                f"{key}: the SQL cannot be parsed: {short_error(error)}",
                value["file"],
                value["line"],
                subject,
            )
            return
        if tree is None or tree.find(exp.Query, exp.Subquery) is not None:
            reads.unknown = True
            self.unknown(
                UnknownCategory.SQL,
                f"{key}: the SQL has a subquery, so what it reads is not known",
                value["file"],
                value["line"],
                subject,
            )
            return
        for column in tree.find_all(exp.Column):
            table = column.table
            placed = stands_for(column.name, references) if not table else None
            if placed is not None:
                found = _FIELD_REF.fullmatch(placed)
                if found is None:
                    reads.unknown = True
                else:
                    self._reference(found.group(1), found.group(2), reads)
            elif not table or table.lower() in (_TABLE_ALIAS, view.lower()):
                if column.name:
                    reads.columns.append(column.name)
            else:
                reads.unknown = True
                self.unknown(
                    UnknownCategory.NOT_LITERAL,
                    f"{key}: {column.sql(dialect=self.dialect)} names the table "
                    f"alias {table!r}, which the reader cannot follow",
                    value["file"],
                    value["line"],
                    subject,
                )


class _Reads:
    def __init__(self) -> None:
        self.columns: list[str] = []
        self.fields: list[list[str | None]] = []
        self.unknown = False
        self.default = False

    def to_json(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if self.columns:
            out["columns"] = list(dict.fromkeys(self.columns))
        if self.fields:
            out["fields"] = list({tuple(f): f for f in self.fields}.values())
        if self.unknown:
            out["unknown"] = True
        if self.default:
            out["default"] = True
        return out


def _reads_its_name(field: dict[str, Any]) -> bool:
    """Whether a field with no SQL reads the column named like it."""
    if field["kind"] in _NO_DEFAULT or _CASE in field:
        return False
    if field["kind"] == "measure" and field.get("type", _COUNT) == _COUNT:
        return False
    return not (field["kind"] == "dimension_group" and field.get("type") == "duration")


def group_of(name: str, groups: dict[str, dict[str, Any]]) -> str | None:
    """The dimension group a field's name is one of the timeframes or intervals of: ``created``
    for ``created_date``, ``since`` for ``days_since``. ``groups`` are the view's, by name."""
    for group, field in groups.items():
        if field.get("type") == "duration":
            intervals = field.get("intervals") or INTERVALS
            if any(name == f"{interval}s_{group}" for interval in intervals):
                return group
            continue
        prefix = f"{group}_"
        if not name.startswith(prefix):
            continue
        timeframe = name[len(prefix) :]
        declared = field.get("timeframes")
        if declared:
            if timeframe in declared:
                return group
        elif timeframe in TIMEFRAMES or _NUMBERED.fullmatch(timeframe):
            return group
    return None
