"""Lightdash's tables, dimensions and metrics, from the dbt graph's ``meta`` (task 9.5).

Lightdash 3.240.3 builds them from the manifest (``compiler/translator.ts``). The reader follows
it, from the graph the manifest was indexed into, as far as files can show:

- **Tables** are dbt models and seeds, not ephemeral, each named as its node, or
  ``<package>__<name>`` when two packages' nodes share a name. ``meta`` is merged with
  ``config.meta``, the latter winning (the graph keeps ``config.meta`` for a node).
- **A dimension** is each column the graph lists. Its record key is the column's name; its name is
  ``meta.dimension.name`` or that; its SQL is ``meta.dimension.sql`` or ``${TABLE}.<column>``. A
  date or timestamp dimension has interval dimensions, ``<column>_<interval>``: by default ``day``,
  ``week``, ``month``, ``quarter`` and ``year``, and ``raw`` too for a timestamp; ``time_intervals``
  lists others, or turns them off with ``OFF`` or ``false``.
- **An additional dimension** (``additional_dimensions``, under a column or on the model) is a
  dimension of its own name, whose SQL is its ``sql``, or ``${TABLE}.<its name>`` under a column.
- **A metric** (``metrics``, under a column or on the model) is named by its key. Under a column,
  its SQL is its ``sql`` or the column's dimension's; on the model, ``sql`` is required. A metric
  of a column wins over a model's of the same name.
- **Joins** (``meta.joins``) name a model (``join``), with an ``alias``, and a ``sql_on``. Each
  key of ``meta.explores`` is another explore on the model, with joins of its own.

What becomes a column of the table node (the mapping note): a metric, and a custom dimension, which
is an additional dimension or a dimension whose SQL is not its own column. A plain dimension is the
model's column itself.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

from lineagepilot_core.graph.model import MetadataGraph, Node, NodeKind
from lineagepilot_core.steps import Steps, finish

# The meta keys that show Lightdash reads a model (D-i), at model and at column level
MODEL_KEYS = frozenset({"metrics", "joins", "additional_dimensions"})
COLUMN_KEYS = frozenset({"dimension", "metrics", "additional_dimensions"})
# Lightdash's own time frames (types/timeFrames.ts), by the name a dimension's interval has
TIME_FRAMES = frozenset(
    {
        "raw",
        "year",
        "quarter",
        "month",
        "week",
        "day",
        "hour",
        "minute",
        "second",
        "millisecond",
        "day_of_week_index",
        "day_of_month_num",
        "day_of_year_num",
        "week_num",
        "month_num",
        "quarter_num",
        "year_num",
        "day_of_week_name",
        "month_name",
        "quarter_name",
        "hour_of_day_num",
        "minute_of_hour_num",
    }
)
_DATE_DEFAULT = ("day", "week", "month", "quarter", "year")
_TIMESTAMP_DEFAULT = ("raw", *_DATE_DEFAULT)
_TABLE_KINDS = frozenset({NodeKind.MODEL, NodeKind.SEED})


@dataclass
class Dimension:
    key: str  # the record key: the column's name, or an additional dimension's
    name: str  # what a chart's field ID names it by
    sql: str
    custom: bool  # a column of the table node, not the model's own column
    type: str | None = None
    intervals: tuple[str, ...] = ()
    column: str | None = None  # the column it is the dimension of, if any


@dataclass
class Metric:
    name: str
    sql: str | None
    type: str | None
    column: str | None = None  # the column it is declared under, if any
    filters: list[str] = field(default_factory=list)


@dataclass
class Join:
    model: str  # the table it joins, by name
    alias: str
    sql_on: str | None


@dataclass
class Table:
    name: str
    node: Node
    meta: dict[str, Any]
    dimensions: dict[str, Dimension] = field(default_factory=dict)
    metrics: dict[str, Metric] = field(default_factory=dict)
    joins: list[Join] = field(default_factory=list)
    explores: dict[str, list[Join]] = field(default_factory=dict)
    # (the field, the meta key, what is wrong) for what Lightdash would refuse
    problems: list[tuple[str | None, str, str]] = field(default_factory=list)
    # Whether its meta shows Lightdash reads it (D-i)
    lightdash: bool = False
    # Each dimension by the names a field ID can give it: its own, and each interval's
    by_name: dict[str, Dimension] = field(default_factory=dict)

    def index(self) -> None:
        self.by_name = {}
        for dimension in self.dimensions.values():
            if dimension.column is not None:
                for interval in dimension.intervals:
                    self.by_name.setdefault(f"{dimension.column}_{interval}", dimension)
        for dimension in self.dimensions.values():
            self.by_name[dimension.name] = dimension

    def dimension(self, name: str) -> Dimension | None:
        """A dimension by the name a field ID gives it, its intervals' included."""
        return self.by_name.get(name)


def tables(graph: MetadataGraph) -> dict[str, Table]:
    """Every model and seed as Lightdash would make it a table, by the table's name."""
    return finish(tables_in_steps(graph))


def tables_in_steps(graph: MetadataGraph) -> Steps[dict[str, Table]]:
    """``tables``, a model at a step: at 5,000 models, reading every model's ``meta`` and columns
    takes about 0.15 s (LP-qji)."""
    nodes = [
        n
        for n in graph.nodes.values()
        if n.kind in _TABLE_KINDS and n.materialization != "ephemeral" and n.file_path
    ]
    named: defaultdict[str, list[Node]] = defaultdict(list)
    for node in nodes:
        named[node.name].append(node)
    out: dict[str, Table] = {}
    for name, found in named.items():
        yield
        packages = {n.package for n in found}
        for node in _latest(found):
            table = name if len(packages) == 1 else f"{node.package}__{name}"
            out[table] = _table(graph, table, node)
    return out


def _latest(nodes: list[Node]) -> list[Node]:
    """A model's versions share a name, and its latest wins; other packages' nodes are kept."""
    by_package: dict[str | None, Node] = {}
    for node in sorted(nodes, key=lambda n: _version(n.version)):
        by_package[node.package] = node
    return list(by_package.values())


def _version(value: Any) -> tuple[int, str]:
    text = str(value) if value is not None else ""
    return (int(text), text) if text.isdigit() else (-1, text)


def _table(graph: MetadataGraph, name: str, node: Node) -> Table:
    meta = node.meta if isinstance(node.meta, dict) else {}
    table = Table(name, node, meta)
    table.lightdash = any(key in meta for key in MODEL_KEYS)
    for column in graph.columns_of(node.id):
        column_meta = column.meta if isinstance(column.meta, dict) else {}
        if any(key in column_meta for key in COLUMN_KEYS):
            table.lightdash = True
        _column(table, column.name, column.data_type, column_meta)
    for key, raw in _dict(meta.get("additional_dimensions")).items():
        spec = _dict(raw)
        if not isinstance(spec.get("sql"), str) or not spec.get("type"):
            table.problems.append((key, "additional_dimensions", "it needs both a type and sql"))
            continue
        if key in table.dimensions or key in table.metrics:
            continue
        table.dimensions[key] = Dimension(key, key, spec["sql"], True, _text(spec.get("type")))
    for key, raw in _dict(meta.get("metrics")).items():
        if key in table.metrics:
            continue  # a column's metric of the same name wins
        spec = _dict(raw)
        table.metrics[key] = Metric(
            key, _text(spec.get("sql")), _text(spec.get("type")), None, _filters(spec)
        )
    for key in [k for k in table.metrics if k in table.dimensions]:
        del table.metrics[key]  # Lightdash drops a metric named like a dimension
    table.joins = _joins(meta.get("joins"))
    for explore, raw in _dict(meta.get("explores")).items():
        spec = _dict(raw)
        table.explores[explore] = _joins(spec.get("joins")) if "joins" in spec else table.joins
    table.index()
    return table


def _column(table: Table, name: str, data_type: str | None, meta: dict[str, Any]) -> None:
    spec = _dict(meta.get("dimension"))
    default = f"${{TABLE}}.{name}"
    sql = _text(spec.get("sql")) or default
    kind = _type(_text(spec.get("type")) or data_type)
    table.dimensions[name] = Dimension(
        key=name,
        name=_text(spec.get("name")) or name,
        sql=sql,
        custom=sql.strip() != default,
        type=kind,
        intervals=_intervals(kind, spec.get("time_intervals")),
        column=name,
    )
    for key, raw in _dict(meta.get("additional_dimensions")).items():
        sub = _dict(raw)
        sub_kind = _type(_text(sub.get("type")) or data_type)
        table.dimensions[key] = Dimension(
            key=key,
            name=key,
            sql=_text(sub.get("sql")) or f"${{TABLE}}.{key}",
            custom=True,
            type=sub_kind,
            intervals=_intervals(sub_kind, sub.get("time_intervals")),
            column=key,
        )
    for key, raw in _dict(meta.get("metrics")).items():
        spec_metric = _dict(raw)
        table.metrics[key] = Metric(
            key,
            _text(spec_metric.get("sql")) or sql,
            _text(spec_metric.get("type")),
            name,
            _filters(spec_metric),
        )


def _type(value: str | None) -> str | None:
    """A dimension's type, as Lightdash names the two that have intervals."""
    text = (value or "").lower()
    if text == "date":
        return "date"
    if "timestamp" in text or "datetime" in text:
        return "timestamp"
    return text or None


def _intervals(kind: str | None, value: Any) -> tuple[str, ...]:
    """A date or timestamp dimension's intervals (translator.ts, isInterval)."""
    if kind not in ("date", "timestamp") or value is False or value == "OFF":
        return ()
    if isinstance(value, list):
        return tuple(str(v).lower() for v in value if isinstance(v, str))
    return _TIMESTAMP_DEFAULT if kind == "timestamp" else _DATE_DEFAULT


def _joins(value: Any) -> list[Join]:
    out = []
    for raw in value if isinstance(value, list) else ():
        spec = _dict(raw)
        model = _text(spec.get("join"))
        if model:
            out.append(Join(model, _text(spec.get("alias")) or model, _text(spec.get("sql_on"))))
    return out


def _filters(spec: dict[str, Any]) -> list[str]:
    """The dimensions a metric's filters name: each is ``{<dimension>: <value>}``."""
    out = []
    for item in spec.get("filters") if isinstance(spec.get("filters"), list) else ():
        out += [k for k in _dict(item) if isinstance(k, str)]
    return out


def _dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _text(value: Any) -> str | None:
    return value.strip() or None if isinstance(value, str) else None
