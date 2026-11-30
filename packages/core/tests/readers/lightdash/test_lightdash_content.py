"""Lightdash charts and dashboards as code (task 9.5): what each file names, before linking."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from lineagepilot_core.readers.lightdash import content
from lineagepilot_core.readers.lightdash.scan import scan_lightdash

CHART = """\
version: 1
name: Revenue
slug: revenue
spaceSlug: shop
tableName: orders
dashboardSlug: sales
metricQuery:
  exploreName: orders
  dimensions: [orders_created_at_month, customers_region]
  metrics: [orders_total, orders_margin]
  filters:
    dimensions:
      and:
        - target: {fieldId: orders_status}
          operator: equals
          values: [done]
        - or:
            - target: {fieldId: customers_city}
              operator: isNull
    metrics:
      or:
        - target: {fieldId: orders_total}
          operator: greaterThan
  sorts:
    - {fieldId: orders_created_at_month, descending: true}
    - {fieldId: share, descending: false}
  tableCalculations:
    - name: share
      displayName: Share
      sql: ${orders.total} / SUM(${orders.total}) OVER ()
  additionalMetrics:
    - {name: margin, table: orders, type: sum, sql: "${TABLE}.amount - ${TABLE}.cost"}
    - {name: buyers, table: customers, type: count_distinct, baseDimensionName: id}
  customDimensions:
    - {id: amount_bins, name: Amount bins, table: orders, type: bin, dimensionId: orders_amount}
    - {id: is_big, name: Big, table: orders, type: sql, sql: "${orders.amount} > 100"}
pivotConfig:
  columns: [customers_region]
merge:
  queries:
    second:
      explore: customers
      dimensions: [customers_name]
chartConfig: {type: table, config: {}}
"""
DASHBOARD = """\
version: 1
name: Sales
slug: sales
spaceSlug: shop
tabs: []
tiles:
  - type: saved_chart
    properties: {chartSlug: revenue, title: Revenue}
  - type: markdown
    properties: {title: Notes, content: hi}
  - type: sql_chart
    properties: {chartSlug: raw}
filters:
  dimensions:
    - target: {fieldId: orders_status, tableName: orders}
      operator: equals
  metrics:
    - id: m
      target: {fieldId: orders_total, tableName: orders}
      operator: greaterThan
"""


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def read(root: Path, files: dict[str, str]) -> dict[str, Any]:
    for relative, text in files.items():
        write(root, relative, text)
    return scan_lightdash(root, root, ["."])


def unknowns(scan: dict[str, Any]) -> list[tuple[str, str, int, str | None, str]]:
    return [
        (u["category"], u["file"], u["line"], u["subject"], u["reason"]) for u in scan["unknowns"]
    ]


class TestCharts:
    @pytest.fixture
    def chart(self, tmp_path) -> dict[str, Any]:
        [chart] = read(tmp_path, {"lightdash/charts/revenue.yml": CHART})["charts"]
        return chart

    def test_where_it_is(self, chart):
        assert (chart["slug"], chart["name"], chart["file"], chart["line"]) == (
            "revenue",
            "Revenue",
            "lightdash/charts/revenue.yml",
            3,
        )
        assert (chart["explore"], chart["dashboard"], chart["unknown"]) == (
            "orders",
            "sales",
            False,
        )

    def test_every_field_it_names_with_its_line(self, chart):
        assert [(f["id"], f["line"]) for f in chart["fields"]] == [
            ("orders_created_at_month", 9),
            ("customers_region", 9),
            ("orders_total", 10),
            ("orders_margin", 10),
            ("orders_created_at_month", 25),
            ("share", 26),
            ("orders_status", 14),
            ("customers_city", 18),
            ("orders_total", 22),
            ("customers_region", 38),
        ]

    def test_its_custom_fields_and_table_calculations(self, chart):
        assert [(m["name"], m["table"], m["sql"], m["base"]) for m in chart["custom_metrics"]] == [
            ("margin", "orders", "${TABLE}.amount - ${TABLE}.cost", None),
            ("buyers", "customers", None, "id"),
        ]
        assert [(d["id"], d["dimension"], d["sql"]) for d in chart["custom_dimensions"]] == [
            ("amount_bins", "orders_amount", None),
            ("is_big", None, "${orders.amount} > 100"),
        ]
        assert chart["calculations"] == ["share"]
        assert [r["name"] for r in chart["references"]] == ["orders.total", "orders.total"]

    def test_its_merged_queries(self, chart):
        assert chart["merged"] == [
            {"explore": "customers", "fields": [{"id": "customers_name", "line": 43}]}
        ]

    def test_the_table_name_when_the_query_names_no_explore(self, tmp_path):
        text = CHART.replace("  exploreName: orders\n", "")
        [chart] = read(tmp_path, {"charts/c.yml": text})["charts"]
        assert chart["explore"] == "orders"

    def test_a_slug_used_twice_is_read_once(self, tmp_path):
        scan = read(tmp_path, {"charts/a.yml": CHART, "charts/b.yml": CHART})
        assert [c["file"] for c in scan["charts"]] == ["charts/a.yml"]


class TestDashboards:
    def test_its_charts_and_its_filters(self, tmp_path):
        [board] = read(tmp_path, {"lightdash/dashboards/sales.yml": DASHBOARD})["dashboards"]
        assert (board["slug"], board["name"], board["line"]) == ("sales", "Sales", 3)
        assert board["charts"] == [{"slug": "revenue", "line": 8}]
        assert board["filters"] == [
            {"field": "orders_status", "table": "orders", "line": 15},
            {"field": "orders_total", "table": "orders", "line": 19},
        ]


class TestUnknowns:
    @pytest.mark.parametrize(
        ("text", "category", "line", "reason"),
        [
            ("version: 1\nname: [\n", "syntax_error", 3, "the YAML cannot be parsed: "),
            ("- a\n- b\n", "syntax_error", 1, "the file is not one chart or dashboard"),
            ("version: 2\nslug: x\n", "format_version", 1, "the file is version 2 of"),
            ("version: 1\nname: no slug\n", "syntax_error", 1, "the chart has no slug"),
        ],
    )
    def test_a_file_it_cannot_read(self, tmp_path, text, category, line, reason):
        scan = read(tmp_path, {"charts/c.yml": text})
        [(found, file, at, subject, said)] = unknowns(scan)
        assert (found, file, at, subject) == (category, "charts/c.yml", line, None)
        assert said.startswith(reason) and scan["charts"] == []
        assert scan["unknowns"][0]["whole_file"] is True

    def test_a_dashboard_with_no_slug(self, tmp_path):
        scan = read(tmp_path, {"dashboards/d.yml": "version: 1\nname: x\n"})
        assert unknowns(scan)[0][4] == "the dashboard has no slug"

    def test_an_empty_file(self, tmp_path):
        assert unknowns(read(tmp_path, {"charts/c.yml": ""}))[0][0] == "syntax_error"

    def test_a_sql_chart(self, tmp_path):
        text = "version: 1\nname: Raw\nslug: raw\nsql: select * from orders\nchartKind: table\n"
        scan = read(tmp_path, {"lightdash/charts/raw.sql.yml": text})
        [chart] = scan["charts"]
        assert chart["unknown"] is True and chart["fields"] == []
        assert unknowns(scan) == [
            (
                "sql",
                "lightdash/charts/raw.sql.yml",
                4,
                "lightdash:chart.raw",
                "a SQL chart: what its SQL reads is not read",
            )
        ]

    def test_a_chart_on_a_virtual_view(self, tmp_path):
        view = "version: 1\ncontentType: virtual_view\nslug: recent\nsql: select 1\n"
        text = CHART.replace("tableName: orders", "tableName: recent").replace(
            "exploreName: orders", "exploreName: recent"
        )
        scan = read(
            tmp_path,
            {"lightdash/virtual-views/recent.yml": view, "lightdash/charts/c.yml": text},
        )
        assert scan["virtual_views"] == ["recent"]
        [(category, _, line, subject, reason)] = unknowns(scan)
        assert (category, line, subject) == ("sql", 5, "lightdash:chart.revenue")
        assert "the virtual view 'recent'" in reason

    def test_over_the_cap_is_not_read(self, tmp_path, monkeypatch):
        monkeypatch.setattr(content, "MAX_TOTAL", 10)
        scan = read(tmp_path, {"charts/a.yml": CHART, "charts/b.yml": CHART})
        [(category, file, _, subject, reason)] = unknowns(scan)
        assert (category, file, subject) == ("limit", "charts/b.yml", None)
        assert "over 0 MB of Lightdash files" in reason

    def test_a_file_that_cannot_be_read(self, tmp_path, monkeypatch):
        monkeypatch.setattr(content, "read_capped", lambda *args: None)
        scan = read(tmp_path, {"charts/a.yml": CHART})
        assert scan["charts"] == [] and scan["problems"] == ["charts/a.yml could not be read"]

    def test_a_file_over_its_size(self, tmp_path, monkeypatch):
        from lineagepilot_core.readers.lightdash import discovery

        monkeypatch.setattr(discovery, "FILE_SIZE_CAP", 4)
        scan = read(tmp_path, {"charts/a.yml": CHART})
        assert unknowns(scan)[0][:2] == ("limit", "charts/a.yml")


class TestTheScan:
    def test_its_shape(self, tmp_path):
        scan = read(
            tmp_path,
            {"lightdash/charts/revenue.yml": CHART, "lightdash/dashboards/sales.yml": DASHBOARD},
        )
        assert scan["tool"] == "lightdash" and scan["project"] == "."
        assert scan["files"]["charts"] == ["lightdash/charts/revenue.yml"]
        assert set(scan["hashes"]) == {
            "lightdash/charts/revenue.yml",
            "lightdash/dashboards/sales.yml",
        }
        assert scan["annotations"] == {"file": None, "acknowledged": [], "consumers": []}

    def test_declared_consumers_with_a_lightdash_id(self, tmp_path):
        write(
            tmp_path,
            ".lineagepilot/lineage.yml",
            "version: 1\nconsumers:\n  - {id: lightdash:chart.saved, consumes: [model.p.a]}\n"
            "  - {id: tableau:wb, consumes: [model.p.a]}\n",
        )
        scan = read(tmp_path, {})
        assert [c["id"] for c in scan["annotations"]["consumers"]] == ["lightdash:chart.saved"]
