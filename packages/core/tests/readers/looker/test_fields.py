"""What each field of a view reads (task 9.4): in the reader's child process, before linking."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from lineagepilot_core.readers.looker.fields import group_of
from lineagepilot_core.readers.looker.scan import scan_looker


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def read_view(root: Path, body: str, **options: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    write(root, "v.view.lkml", f"view: v {{\n  sql_table_name: s.t ;;\n{body}}}\n")
    scan = scan_looker(root, root, ["."], **options)
    [view] = [v for v in scan["views"] if v["name"] == "v"]
    return {f["name"]: f.get("reads") for f in view["fields"]}, scan


def unknowns(scan: dict[str, Any]) -> list[tuple[str, int, str | None, str]]:
    return [(u["category"], u["line"], u["subject"], u["reason"]) for u in scan["unknowns"]]


class TestOneReference:
    @pytest.mark.parametrize(
        ("sql", "reads"),
        [
            ("${TABLE}.amount", {"columns": ["amount"]}),
            ("  ${TABLE}.amount  ", {"columns": ["amount"]}),
            ("${total}", {"fields": [[None, "total"]]}),
            ("${orders.total}", {"fields": [["orders", "total"]]}),
            ("amount", {"columns": ["amount"]}),
            ("NULL", {}),
            ("TRUE", {}),
        ],
    )
    def test_without_sqlglot(self, tmp_path, sql, reads):
        found, scan = read_view(tmp_path, f"  dimension: d {{ sql: {sql} ;; }}\n")
        assert found["d"] == reads and scan["unknowns"] == []


class TestTheDefault:
    """Looker's reference: a field with no SQL reads the column named like it, but a count."""

    @pytest.mark.parametrize(
        ("field", "reads"),
        [
            ("dimension: city {}", {"columns": ["city"], "default": True}),
            ("dimension_group: city { type: time }", {"columns": ["city"], "default": True}),
            ("measure: city { type: sum }", {"columns": ["city"], "default": True}),
            ("measure: city { type: count_distinct }", {"columns": ["city"], "default": True}),
            ("measure: city { type: count }", {}),
            ("measure: city {}", {}),
            ("parameter: city { type: string }", {}),
            ("filter: city { type: string }", {}),
            ("dimension_group: city { type: duration }", {}),
        ],
    )
    def test_what_reads_its_own_name(self, tmp_path, field, reads):
        found, _ = read_view(tmp_path, f"  {field}\n")
        assert found["city"] == reads


class TestEveryValue:
    def test_a_duration_reads_its_start_and_end(self, tmp_path):
        body = (
            "  dimension_group: since {\n    type: duration\n    intervals: [day]\n"
            "    sql_start: ${TABLE}.created_at ;;\n    sql_end: ${ended_raw} ;;\n  }\n"
        )
        found, _ = read_view(tmp_path, body)
        assert found["since"] == {"columns": ["created_at"], "fields": [[None, "ended_raw"]]}

    def test_a_location_reads_its_latitude_and_longitude(self, tmp_path):
        body = (
            "  dimension: here {\n    type: location\n    sql_latitude: ${TABLE}.lat ;;\n"
            "    sql_longitude: ${TABLE}.lon ;;\n  }\n"
        )
        found, _ = read_view(tmp_path, body)
        assert found["here"] == {"columns": ["lat", "lon"]}

    def test_a_measure_reads_its_distinct_key_and_its_filters(self, tmp_path):
        body = (
            "  measure: m {\n    type: sum_distinct\n    sql: ${TABLE}.amount ;;\n"
            "    sql_distinct_key: ${id} ;;\n"
            '    filters: [status: "done", region: "-EU"]\n  }\n'
        )
        found, _ = read_view(tmp_path, body)
        assert found["m"] == {
            "columns": ["amount"],
            "fields": [[None, "id"], [None, "status"], [None, "region"]],
        }

    def test_a_count_with_filters(self, tmp_path):
        found, _ = read_view(
            tmp_path, '  measure: n {\n    type: count\n    filters: [ok: "yes"]\n  }\n'
        )
        assert found["n"] == {"fields": [[None, "ok"]]}

    @pytest.mark.parametrize(
        ("filters", "fields"),
        [
            ('filters: { field: metric  value: "Total" }', [[None, "metric"]]),
            (
                'filters: { field: metric value: "Total" }\n'
                '    filters: { field: region value: "-EU" }',
                [[None, "metric"], [None, "region"]],
            ),
            (
                'filters: [status: "done"]\n    filters: { field: region value: "-EU" }',
                [[None, "status"], [None, "region"]],
            ),
            ('filters: { value: "no field" }', None),
        ],
    )
    def test_a_measure_s_filters_in_the_block_form(self, tmp_path, filters, fields):
        """The older form of filters: [metric: "Total"] (LP-ngp)."""
        found, _ = read_view(tmp_path, f"  measure: n {{\n    type: count\n    {filters}\n  }}\n")
        assert found["n"] == ({"fields": fields} if fields else {})


class TestCaseDimensions:
    """A ``case:`` dimension reads what each of its ``when:`` conditions reads, and no column
    named like itself (LP-qezc)."""

    BAND = (
        "  dimension: band {\n    case: {\n"
        '      when: {\n        sql: ${years} < 1 ;;\n        label: "Under 1"\n      }\n'
        "      when: {\n        sql: ${TABLE}.tier = 'gold' ;;\n        label: \"Gold\"\n      }\n"
        '      when: {\n        sql: ${orders.total} > 5 ;;\n        label: "Big"\n      }\n'
        '      else: "Other"\n    }\n  }\n'
    )

    def test_each_when_is_read(self, tmp_path):
        found, scan = read_view(tmp_path, self.BAND)
        assert found["band"] == {
            "columns": ["tier"],
            "fields": [[None, "years"], ["orders", "total"]],
        }
        assert scan["unknowns"] == []

    @pytest.mark.parametrize(
        "case",
        ['case: { else: "Other" }', 'case: { when: { label: "No SQL" } }', "case: {}"],
    )
    def test_without_a_condition_it_reads_nothing(self, tmp_path, case):
        found, _ = read_view(tmp_path, f"  dimension: band {{\n    {case}\n  }}\n")
        assert found["band"] == {}

    def test_a_condition_that_cannot_be_parsed(self, tmp_path):
        body = (
            "  dimension: band {\n    case: {\n"
            '      when: {\n        sql: ${years} < ((( ;;\n        label: "Bad"\n      }\n'
            '      when: {\n        sql: ${TABLE}.tier = 1 ;;\n        label: "Gold"\n      }\n'
            "    }\n  }\n"
        )
        found, scan = read_view(tmp_path, body)
        assert found["band"] == {"columns": ["tier"], "unknown": True}
        [(category, line, subject, reason)] = unknowns(scan)
        assert (category, line, subject) == ("sql", 6, "looker:view.v#band")
        assert reason.startswith("when: the SQL cannot be parsed")

    def test_liquid_in_a_condition_is_an_unknown_already(self, tmp_path):
        body = (
            "  dimension: band {\n    case: {\n"
            '      when: {\n        sql: {% if x %}1{% endif %} = 1 ;;\n        label: "A"\n'
            "      }\n    }\n  }\n"
        )
        found, scan = read_view(tmp_path, body)
        assert found["band"] == {"unknown": True}
        assert [u[0] for u in unknowns(scan)] == ["liquid"]

    def test_a_refinement_s_conditions_take_the_place_of_the_base_s(self, tmp_path):
        write(tmp_path, "m.model.lkml", 'include: "*.view"\n')
        write(
            tmp_path,
            "r.view.lkml",
            "view: +v {\n  dimension: band {\n    case: {\n"
            '      when: {\n        sql: ${TABLE}.score > 9 ;;\n        label: "Top"\n      }\n'
            "    }\n  }\n}\n",
        )
        read_view(tmp_path, self.BAND)
        scan = scan_looker(tmp_path, tmp_path, ["."])
        [view] = [v for v in scan["views"] if v["name"] == "v" and v["models"] == ["m"]]
        [band] = [f for f in view["fields"] if f["name"] == "band"]
        assert band["reads"] == {"columns": ["score"]}


class TestThroughSqlglot:
    def test_columns_and_fields_in_an_expression(self, tmp_path):
        sql = (
            "CASE WHEN ${TABLE}.status = 'x' THEN ${amount} + ${other.cost} ELSE v.fallback END"
            " * COALESCE(rate, 1)"
        )
        found, scan = read_view(tmp_path, f"  dimension: d {{ sql: {sql} ;; }}\n")
        assert sorted(found["d"]["columns"]) == ["fallback", "rate", "status"]
        assert sorted(found["d"]["fields"], key=str) == [["other", "cost"], [None, "amount"]]
        assert scan["unknowns"] == []

    def test_quoted_columns(self, tmp_path):
        found, _ = read_view(tmp_path, '  dimension: d { sql: LOWER(${TABLE}."Full Name") ;; }\n')
        assert found["d"] == {"columns": ["Full Name"]}

    def test_another_tables_alias_is_not_followed(self, tmp_path):
        found, scan = read_view(tmp_path, "  dimension: d { sql: o.amount + 1 ;; }\n")
        assert found["d"] == {"unknown": True}
        assert unknowns(scan) == [
            (
                "not_literal",
                3,
                "looker:view.v#d",
                "sql: o.amount names the table alias 'o', which the reader cannot follow",
            )
        ]

    def test_a_subquery_is_not_read(self, tmp_path):
        sql = "(SELECT COUNT(*) FROM orders o WHERE o.user_id = ${TABLE}.id)"
        found, scan = read_view(tmp_path, f"  dimension: d {{ sql: {sql} ;; }}\n")
        assert found["d"] == {"unknown": True}
        assert unknowns(scan) == [
            (
                "sql",
                3,
                "looker:view.v#d",
                "sql: the SQL has a subquery, so what it reads is not known",
            )
        ]

    def test_another_views_table_is_a_subquery(self, tmp_path):
        found, _ = read_view(tmp_path, "  dimension: d { sql: ${other.SQL_TABLE_NAME} ;; }\n")
        assert found["d"] == {"unknown": True}

    def test_sql_that_cannot_be_parsed(self, tmp_path):
        found, scan = read_view(tmp_path, "  dimension: d { sql: ${TABLE}.a + ((( ;; }\n")
        assert found["d"] == {"unknown": True}
        [(category, line, subject, reason)] = unknowns(scan)
        assert (category, line, subject) == ("sql", 3, "looker:view.v#d")
        assert reason.startswith("sql: the SQL cannot be parsed: ")

    def test_a_reference_that_is_not_a_field(self, tmp_path):
        found, _ = read_view(tmp_path, "  dimension: d { sql: ${a b} + 1 ;; }\n")
        assert found["d"] == {"unknown": True}

    def test_the_dialect_reads_its_own_functions(self, tmp_path):
        sql = "DATE_TRUNC(${TABLE}.created_at, MONTH)"
        found, _ = read_view(
            tmp_path, f"  dimension: d {{ sql: {sql} ;; }}\n", sql_dialect="bigquery"
        )
        assert found["d"] == {"columns": ["created_at"]}


class TestWhatIsNotRead:
    def test_liquid_is_an_unknown_already(self, tmp_path):
        found, scan = read_view(tmp_path, "  dimension: d { sql: {% if x %}1{% endif %} ;; }\n")
        assert found["d"] == {"unknown": True}
        assert [u[0] for u in unknowns(scan)] == ["liquid"]

    def test_a_view_that_must_be_extended_is_not_read(self, tmp_path):
        write(tmp_path, "v.view.lkml", "view: b {\n  extension: required\n  dimension: d {}\n}\n")
        [view] = scan_looker(tmp_path, tmp_path, ["."])["views"]
        assert "reads" not in view["fields"][0]


class TestDimensionGroups:
    GROUPS = {
        "created": {"type": "time", "timeframes": ["date", "month", "hour3"]},
        "shipped": {"type": "time"},
        "since": {"type": "duration", "intervals": ["day", "week"]},
        "waited": {"type": "duration"},
    }

    @pytest.mark.parametrize(
        ("name", "group"),
        [
            ("created_date", "created"),
            ("created_hour3", "created"),
            ("created_week", None),
            ("shipped_week", "shipped"),
            ("shipped_fiscal_quarter_of_year", "shipped"),
            ("shipped_minute15", "shipped"),
            ("shipped_nonsense", None),
            ("days_since", "since"),
            ("weeks_since", "since"),
            ("hours_since", None),
            ("quarters_waited", "waited"),
            ("created", None),
            ("other_date", None),
        ],
    )
    def test_a_timeframe_or_interval_names_its_group(self, name, group):
        assert group_of(name, self.GROUPS) == group
