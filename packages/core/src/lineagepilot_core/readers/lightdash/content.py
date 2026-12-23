"""Lightdash charts and dashboards as code (task 9.5), in the reader's child process.

Each file is YAML, as ``lightdash download`` writes it at Lightdash 3.240.3, read with
``safe_yaml`` within its budgets. Nothing in it is run. What a file says it reads is kept by name
here, each with its line; the linker resolves the names against the project's tables.

**A chart** (``charts/<slug>.yml``) reads, from its ``metricQuery`` on the explore
``exploreName`` (else its ``tableName``):

- the field IDs of its ``dimensions``, ``metrics``, ``sorts``, ``pivotConfig.columns``, and the
  ``target.fieldId`` of each of its filters, at any depth of their ``and`` and ``or`` groups;
- its custom metrics (``additionalMetrics``): the SQL of each, and its ``baseDimensionName``, on
  its ``table``;
- its custom dimensions (``customDimensions``): a bin's ``dimensionId``, and the SQL of a SQL one;
- the ``${table.field}`` names in its table calculations' SQL;
- the queries of its merged results (``merge.queries``), each on its own explore.

A chart that belongs to a dashboard says so (``dashboardSlug``). A field ID is
``<table>_<field>``, which only the explore's tables can split, so the linker splits them.

**A dashboard** (``dashboards/<slug>.yml``) has the charts of its ``saved_chart`` and
``sql_chart`` tiles (``chartSlug``), and filters each on a ``target.fieldId`` in a
``target.tableName``. A SQL chart tile's chart is one of the SQL charts, which share the charts'
slugs (LP-zii).

**A virtual view** (``virtual-views/<slug>.yml``) is an explore Lightdash defines in SQL: only its
slug is kept, so that a chart on it is known to be on SQL.

**A loose file**, below ``charts/`` or ``dashboards/`` (``discovery``), is a chart if its
``contentType`` is ``chart`` or ``sql_chart``, and a dashboard if it is ``dashboard``, as
``lightdash upload`` reads one (LP-jx5). Any other is passed over, as upload passes it over, and
so is one that is not a mapping; one whose YAML cannot be parsed is an unknown, as it may be a
chart.

**Unknowns**, each at its line: a file that is not YAML, or not one chart or dashboard, is
``syntax_error``; a file whose ``version`` is not 1 is ``format_version``, and is not read; a SQL
chart (``sql``, and no ``tableName``), and a chart on a virtual view, are ``sql``, as their SQL is
not read in this phase.
"""

from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Callable, Iterable
from typing import Any

import yaml

from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.common.safe_io import read_capped
from lineagepilot_core.readers.lightdash.discovery import FILE_SIZE_CAP
from lineagepilot_core.readers.lightdash.ids import chart_id

# The charts-as-code format these files are in (contentAsCode/core.ts, currentVersion)
VERSION = 1
# Chart and dashboard YAML read in all, in one workspace
MAX_TOTAL = 64 * 1024 * 1024
# A loose file's contentType, for what it is (contentAsCode/core.ts, ContentAsCodeType)
LOOSE_KINDS = {"chart": "charts", "sql_chart": "charts", "dashboard": "dashboards"}
# The tiles that show a chart, by its slug (LP-zii)
_CHART_TILES = frozenset({"saved_chart", "sql_chart"})
# A field named in SQL: ${table.field}, or ${field}; not Lightdash's own ${lightdash.*}
_REFERENCE = re.compile(r"\$\{((?!(?:lightdash|ld)\.)[a-zA-Z0-9_.-]+)\}")
# Filters nest groups this deep at most before the rest is not read, which the chart's unknown
# says (LP-lny)
MAX_FILTER_DEPTH = 50

Unknown = Callable[[UnknownCategory, str, str, int, str | None], None]


class Content:
    """Reads the chart, dashboard and virtual-view files found."""

    def __init__(self, space: str, unknown: Unknown) -> None:
        self.space = space
        self.unknown = unknown
        self.charts: dict[str, dict[str, Any]] = {}
        self.dashboards: dict[str, dict[str, Any]] = {}
        self.virtual_views: set[str] = set()
        self.loose: dict[str, str] = {}  # each loose file read, and what it was: charts, dashboards
        self.hashes: dict[str, str] = {}
        self.problems: list[str] = []
        self.total = 0

    def read(
        self,
        charts: Iterable[str],
        dashboards: Iterable[str],
        views: Iterable[str],
        loose: Iterable[str] = (),
    ) -> dict[str, Any]:
        for relative in views:
            entries = self._mapping(relative)
            slug = _scalar(entries.get("slug")) if entries is not None else None
            if slug:
                self.virtual_views.add(slug)
        for relative in charts:
            entries = self._mapping(relative)
            if entries is not None:
                self._chart(entries, relative)
        for relative in dashboards:
            entries = self._mapping(relative)
            if entries is not None:
                self._dashboard(entries, relative)
        for relative in loose:
            entries = self._mapping(relative, loose=True)
            if entries is None:
                continue
            kind = self.loose[relative] = LOOSE_KINDS[_scalar(entries.get("contentType")) or ""]
            (self._chart if kind == "charts" else self._dashboard)(entries, relative)
        return {
            "charts": sorted(self.charts.values(), key=lambda c: (c["slug"], c["file"])),
            "dashboards": sorted(self.dashboards.values(), key=lambda d: (d["slug"], d["file"])),
            "virtual_views": sorted(self.virtual_views),
        }

    # A file

    def _mapping(self, relative: str, loose: bool = False) -> dict[str, yaml.Node] | None:
        """A file's top-level mapping, if it is one of its format's version; for a loose file,
        only if its ``contentType`` says it is a chart or a dashboard."""
        if self.total > MAX_TOTAL:
            self.unknown(
                UnknownCategory.LIMIT,
                f"the workspace has over {MAX_TOTAL // 2**20} MB of Lightdash files, and this "
                "file was not read",
                relative,
                1,
                None,
            )
            return None
        data = read_capped(os.path.join(self.space, relative), FILE_SIZE_CAP, self.space)
        if data is None:  # replaced or grown since discovery
            self.problems.append(f"{relative} could not be read")
            return None
        self.total += len(data)
        self.hashes[relative] = hashlib.sha256(data).hexdigest()
        try:
            root = safe_yaml.compose(data)
        except yaml.YAMLError as error:
            mark = getattr(error, "problem_mark", None) or getattr(error, "context_mark", None)
            reason = " ".join(str(getattr(error, "problem", None) or error).split())[:200]
            self._file_unknown(
                UnknownCategory.SYNTAX_ERROR,
                f"the YAML cannot be parsed: {reason}",
                relative,
                mark.line + 1 if mark is not None else 1,
            )
            return None
        entries = _mapping(root) if isinstance(root, yaml.MappingNode) else None
        if loose and (entries is None or _scalar(entries.get("contentType")) not in LOOSE_KINDS):
            del self.hashes[relative]  # not Lightdash's: upload passes it over
            return None
        if entries is None:
            self._file_unknown(
                UnknownCategory.SYNTAX_ERROR, "the file is not one chart or dashboard", relative, 1
            )
            return None
        version = entries.get("version")
        if version is not None and _scalar(version) != str(VERSION):
            self._file_unknown(
                UnknownCategory.FORMAT_VERSION,
                f"the file is version {_scalar(version) or '?'} of Lightdash's charts as code, "
                f"and the reader knows version {VERSION}; it was not read",
                relative,
                _line(version),
            )
            return None
        return entries

    def _file_unknown(self, category: UnknownCategory, reason: str, file: str, line: int) -> None:
        self.unknown(category, reason, file, line, None)

    # Charts

    def _chart(self, entries: dict[str, yaml.Node], file: str) -> None:
        slug = _scalar(entries.get("slug"))
        if not slug:
            self._file_unknown(UnknownCategory.SYNTAX_ERROR, "the chart has no slug", file, 1)
            return
        if slug in self.charts:
            return  # a slug is one chart in a project; the first is read
        query = _mapping(entries.get("metricQuery"))
        table = _scalar(entries.get("tableName"))
        explore = _scalar(query.get("exploreName")) or table
        chart: dict[str, Any] = {
            "slug": slug,
            "name": _scalar(entries.get("name")) or slug,
            "file": file,
            "line": _line(entries.get("slug")),
            "explore": explore,
            "dashboard": _scalar(entries.get("dashboardSlug")),
            "fields": [],
            "references": [],
            "custom_metrics": [],
            "custom_dimensions": [],
            "calculations": [],
            "merged": [],
            "unknown": False,
        }
        self.charts[slug] = chart
        subject = chart_id(slug)
        if "sql" in entries and table is None:
            chart["unknown"] = True
            self.unknown(
                UnknownCategory.SQL,
                "a SQL chart: what its SQL reads is not read",
                file,
                _line(entries.get("sql")),
                subject,
            )
            return
        if explore in self.virtual_views:
            chart["unknown"] = True
            self.unknown(
                UnknownCategory.SQL,
                f"it is on the virtual view {explore!r}, which Lightdash defines in SQL; what "
                "that SQL reads is not read",
                file,
                _line(entries.get("tableName") or query.get("exploreName")),
                subject,
            )
            return
        cut: list[int] = []  # the line of each filter group nested too deep to read
        _query(query, chart["fields"], chart, cut)
        for item in _items(_mapping(entries.get("pivotConfig")).get("columns")):
            _field(item, chart["fields"])
        merge = _mapping(_mapping(entries.get("merge")).get("queries"))
        for name, node in merge.items():
            merged = _mapping(node)
            fields: list[dict[str, Any]] = []
            _query(merged, fields, chart, cut)
            chart["merged"].append(
                {"explore": _scalar(merged.get("explore")) or name, "fields": fields}
            )
        if cut:
            self.unknown(
                UnknownCategory.LIMIT,
                f"its filters nest groups more than {MAX_FILTER_DEPTH} deep, and the fields of "
                "those below that are not read",
                file,
                min(cut),
                subject,
            )

    # Dashboards

    def _dashboard(self, entries: dict[str, yaml.Node], file: str) -> None:
        slug = _scalar(entries.get("slug"))
        if not slug:
            self._file_unknown(UnknownCategory.SYNTAX_ERROR, "the dashboard has no slug", file, 1)
            return
        if slug in self.dashboards:
            return
        charts = []
        for tile in _items(entries.get("tiles")):
            parts = _mapping(tile)
            properties = _mapping(parts.get("properties"))
            chart = _scalar(properties.get("chartSlug"))
            if _scalar(parts.get("type")) in _CHART_TILES and chart:
                charts.append({"slug": chart, "line": _line(properties.get("chartSlug"))})
        filters = []
        for group in ("dimensions", "metrics", "tableCalculations"):
            for rule in _items(_mapping(entries.get("filters")).get(group)):
                target = _mapping(_mapping(rule).get("target"))
                field = _scalar(target.get("fieldId"))
                if field:
                    filters.append(
                        {
                            "field": field,
                            "table": _scalar(target.get("tableName")),
                            "line": _line(target.get("fieldId")),
                        }
                    )
        self.dashboards[slug] = {
            "slug": slug,
            "name": _scalar(entries.get("name")) or slug,
            "file": file,
            "line": _line(entries.get("slug")),
            "charts": charts,
            "filters": filters,
        }


def _query(
    query: dict[str, yaml.Node],
    fields: list[dict[str, Any]],
    chart: dict[str, Any],
    cut: list[int],
) -> None:
    """The fields a query names, into ``fields``, and its custom fields and table calculations,
    into the chart. A filter group nested too deep to read adds its line to ``cut``."""
    for key in ("dimensions", "metrics"):
        for item in _items(query.get(key)):
            _field(item, fields)
    for sort in _items(query.get("sorts")):
        _field(_mapping(sort).get("fieldId"), fields)
    filters = _mapping(query.get("filters"))
    for key in ("dimensions", "metrics"):
        _filters(filters.get(key), fields, 0, cut)
    for item in _items(query.get("additionalMetrics")):
        parts = _mapping(item)
        chart["custom_metrics"].append(
            {
                "name": _scalar(parts.get("name")),
                "table": _scalar(parts.get("table")),
                "sql": _scalar(parts.get("sql")),
                "base": _scalar(parts.get("baseDimensionName")),
                "line": _line(item),
            }
        )
    for item in _items(query.get("customDimensions")):
        parts = _mapping(item)
        chart["custom_dimensions"].append(
            {
                "id": _scalar(parts.get("id")),
                "table": _scalar(parts.get("table")),
                "dimension": _scalar(parts.get("dimensionId")),
                "sql": _scalar(parts.get("sql")),
                "line": _line(item),
            }
        )
    for item in _items(query.get("tableCalculations")):
        name = _scalar(_mapping(item).get("name"))
        if name and name not in chart["calculations"]:
            chart["calculations"].append(name)  # sorts and filters can name it, as it is
        sql = _mapping(item).get("sql")
        for found in _REFERENCE.finditer(_scalar(sql) or ""):
            chart["references"].append({"name": found.group(1), "line": _line(sql)})


def _filters(
    node: yaml.Node | None, fields: list[dict[str, Any]], depth: int, cut: list[int]
) -> None:
    """The fields a filter group's rules target, through its nested and and or groups."""
    if node is None:
        return
    if depth > MAX_FILTER_DEPTH:
        cut.append(_line(node))
        return
    parts = _mapping(node)
    for key in ("and", "or"):
        for item in _items(parts.get(key)):
            _filters(item, fields, depth + 1, cut)
    target = _mapping(parts.get("target"))
    if "fieldId" in target:
        _field(target["fieldId"], fields)


def _field(node: yaml.Node | None, fields: list[dict[str, Any]]) -> None:
    text = _scalar(node)
    if text:
        fields.append({"id": text, "line": _line(node)})


# YAML nodes


def _line(node: yaml.Node | None) -> int:
    return node.start_mark.line + 1 if node is not None else 1


def _mapping(node: yaml.Node | None) -> dict[str, yaml.Node]:
    if not isinstance(node, yaml.MappingNode):
        return {}
    out: dict[str, yaml.Node] = {}
    for key, value in node.value:
        name = _scalar(key)
        if name is not None:
            out.setdefault(name, value)
    return out


def _items(node: yaml.Node | None) -> list[yaml.Node]:
    return list(node.value) if isinstance(node, yaml.SequenceNode) else []


def _scalar(node: yaml.Node | None) -> str | None:
    if isinstance(node, yaml.ScalarNode) and isinstance(node.value, str):
        return node.value.strip() or None
    return None
