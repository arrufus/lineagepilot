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
        assert board["charts"] == [{"slug": "revenue", "line": 8}, {"slug": "raw", "line": 12}]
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


class TestHostileFiles:
    """What a repository's own files can do to the reader: each costs only that file (LP-lny)."""

    @staticmethod
    def nested(depth: int) -> str:
        """A chart whose dimension filters nest ``depth`` and-groups, one per line, with a field
        at the top and one at the bottom."""
        group = "{target: {fieldId: orders_deep}}"
        for _ in range(depth):
            group = "{and: [\n" + group + "\n]}"
        return (
            "version: 1\nname: Deep\nslug: deep\ntableName: orders\nmetricQuery:\n"
            "  exploreName: orders\n  dimensions: [orders_id]\n  filters:\n"
            f"    dimensions: {{and: [{{target: {{fieldId: orders_status}}}}, {group}]}}\n"
        )

    def test_filters_nested_past_the_limit_say_so(self, tmp_path):
        text = self.nested(content.MAX_FILTER_DEPTH + 10)
        scan = read(tmp_path, {"lightdash/charts/deep.yml": text})
        [chart] = scan["charts"]
        assert [f["id"] for f in chart["fields"]] == ["orders_id", "orders_status"]
        [(category, file, line, subject, reason)] = unknowns(scan)
        assert (category, file, subject) == (
            "limit",
            "lightdash/charts/deep.yml",
            "lightdash:chart.deep",
        )
        assert reason == (
            f"its filters nest groups more than {content.MAX_FILTER_DEPTH} deep, and the fields "
            "of those below that are not read"
        )
        # The first group not read: the top group is depth 0, and each group starts a line
        assert line == 9 + content.MAX_FILTER_DEPTH
        assert chart["unknown"] is False

    def test_filters_at_the_limit_are_read(self, tmp_path):
        # The field at the bottom is one deeper than the group it is in
        text = self.nested(content.MAX_FILTER_DEPTH - 1)
        scan = read(tmp_path, {"lightdash/charts/deep.yml": text})
        assert "orders_deep" in [f["id"] for f in scan["charts"][0]["fields"]]
        assert unknowns(scan) == []

    def test_an_alias_bomb(self, tmp_path):
        bomb = "version: 1\nslug: bomb\na: &a [x, x, x, x, x, x, x, x, x, x]\n"
        for name, previous in zip("bcdefghi", "abcdefgh", strict=True):
            bomb += f"{name}: &{name} [{', '.join(f'*{previous}' for _ in range(10))}]\n"
        scan = read(tmp_path, {"lightdash/charts/bomb.yml": bomb, "lightdash/charts/ok.yml": CHART})
        assert [c["slug"] for c in scan["charts"]] == ["revenue"]
        [(category, file, _, subject, reason)] = unknowns(scan)
        assert (category, file, subject) == ("syntax_error", "lightdash/charts/bomb.yml", None)
        assert reason == "the YAML cannot be parsed: the YAML's aliases expand past 1000000 values"

    def test_yaml_nested_too_deeply(self, tmp_path):
        deep = "version: 1\nslug: deep\nx: " + "[" * 20_000 + "]" * 20_000 + "\n"
        scan = read(tmp_path, {"lightdash/charts/deep.yml": deep, "lightdash/charts/ok.yml": CHART})
        assert [c["slug"] for c in scan["charts"]] == ["revenue"]
        [(category, _, _, _, reason)] = unknowns(scan)
        assert (category, reason) == (
            "syntax_error",
            "the YAML cannot be parsed: the YAML is nested too deeply",
        )


class TestLooseFiles:
    """Below charts/ or dashboards/, as content kept by space is: what its contentType says, as
    ``lightdash upload`` reads it (readLooseCodeFiles at 3.240.3; LP-jx5)."""

    def test_a_chart_and_a_dashboard_by_their_content_type(self, tmp_path):
        scan = read(
            tmp_path,
            {
                "content/charts/engineering/revenue.yml": "contentType: chart\n" + CHART,
                "content/dashboards/engineering/sales.yml": "contentType: dashboard\n" + DASHBOARD,
            },
        )
        [chart], [board] = scan["charts"], scan["dashboards"]
        assert (chart["slug"], chart["file"], chart["line"]) == (
            "revenue",
            "content/charts/engineering/revenue.yml",
            4,
        )
        assert chart["fields"] and chart["dashboard"] == "sales"
        charts = [{"slug": "revenue", "line": 9}, {"slug": "raw", "line": 13}]
        assert (board["slug"], board["charts"]) == ("sales", charts)
        assert scan["files"]["charts"] == ["content/charts/engineering/revenue.yml"]
        assert scan["files"]["dashboards"] == ["content/dashboards/engineering/sales.yml"]
        assert set(scan["hashes"]) == set(scan["files"]["charts"] + scan["files"]["dashboards"])
        assert scan["unknowns"] == []

    def test_its_content_type_and_not_its_folder_says_what_it_is(self, tmp_path):
        scan = read(tmp_path, {"charts/space/sales.yml": "contentType: dashboard\n" + DASHBOARD})
        assert [b["slug"] for b in scan["dashboards"]] == ["sales"] and scan["charts"] == []

    def test_a_sql_chart(self, tmp_path):
        text = "contentType: sql_chart\nversion: 1\nslug: raw\nsql: select 1\n"
        [chart] = read(tmp_path, {"charts/space/raw.sql.yml": text})["charts"]
        assert chart["unknown"] is True

    @pytest.mark.parametrize(
        "text",
        [
            "contentType: space\nname: Shop\n",
            "contentType: alert\nversion: 1\nslug: a\n",
            "version: 1\nslug: revenue\n",
            "version: 2\nslug: revenue\n",
            "- a\n- b\n",
            "",
        ],
    )
    def test_any_other_is_passed_over(self, tmp_path, text):
        scan = read(tmp_path, {"charts/space/notes.yml": text})
        assert (scan["charts"], scan["dashboards"], scan["unknowns"]) == ([], [], [])
        assert scan["hashes"] == {} and scan["files"]["charts"] == []

    def test_one_that_cannot_be_parsed_may_be_a_chart(self, tmp_path):
        scan = read(tmp_path, {"charts/space/c.yml": "contentType: chart\nname: [\n"})
        [(category, file, _, subject, _)] = unknowns(scan)
        assert (category, file, subject) == ("syntax_error", "charts/space/c.yml", None)

    def test_a_chart_of_another_version_is_said(self, tmp_path):
        scan = read(tmp_path, {"charts/space/c.yml": "contentType: chart\nversion: 2\nslug: c\n"})
        assert unknowns(scan)[0][0] == "format_version"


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
