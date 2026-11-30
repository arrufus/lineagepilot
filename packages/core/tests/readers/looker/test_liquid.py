"""Liquid in LookML SQL (task 9.2, D-h): templated filters set aside, anything else an unknown."""

from __future__ import annotations

import time

import pytest

from lineagepilot_core.readers.looker import liquid


class TestTags:
    def test_tags_and_output_in_order(self):
        found = liquid.tags("a {% if x %} b {{ y }} c {%- endif -%}")
        assert [(t.name, t.text) for t in found] == [
            ("if", "{% if x %}"),
            (None, "{{ y }}"),
            ("endif", "{%- endif -%}"),
        ]

    def test_text_with_none(self):
        assert liquid.tags("SELECT ${TABLE}.id, '{' AS brace") == []
        assert liquid.read("SELECT 1").text == "SELECT 1"

    def test_a_tag_never_closed_runs_to_the_end(self):
        [tag] = liquid.tags("a {% if x b {% endif %")
        assert tag.end == len("a {% if x b {% endif %") and tag.name == "if"

    def test_a_tag_is_quoted_cut_short(self):
        [tag] = liquid.tags("{% if " + "x " * 100 + "%}")
        assert len(tag.quoted()) == 60 and tag.quoted().endswith("…")


class TestTemplatedFilters:
    def test_a_condition_is_read_as_true(self):
        found = liquid.read(
            "SELECT a FROM t WHERE {% condition region %} t.region {% endcondition %} AND b"
        )
        assert found.text == "SELECT a FROM t WHERE 1=1 AND b"
        assert found.liquid == [] and found.filters == 1

    def test_an_incremental_condition_too(self):
        found = liquid.read("WHERE {% incrementcondition %} created_at {% endincrementcondition %}")
        assert found.text == "WHERE 1=1" and found.liquid == []

    def test_what_is_inside_a_condition_goes_with_it(self):
        found = liquid.read("{% condition f %} {% if x %} a {% endif %} {% endcondition %}")
        assert found.text == "1=1" and found.liquid == []

    def test_dates_are_null(self):
        found = liquid.read("WHERE d >= {% date_start f %} AND d < {%- date_end f -%}")
        assert found.text == "WHERE d >= NULL AND d < NULL" and found.filters == 2

    def test_a_date_written_against_a_name_chooses_a_table(self):
        found = liquid.read("FROM events_{% date_start f %} JOIN x")
        assert [t.name for t in found.liquid] == ["date_start"]
        assert found.text == "FROM events_{% date_start f %} JOIN x"

    def test_a_condition_never_closed_is_liquid(self):
        found = liquid.read("WHERE {% condition f %} t.region")
        assert [t.name for t in found.liquid] == ["condition"]


class TestOtherLiquid:
    @pytest.mark.parametrize(
        "text, name",
        [
            ("SELECT {% parameter metric %}(amount)", "parameter"),
            ("{% if x._in_query %} a {% else %} b {% endif %}", "if"),
            ("FROM {{ _user_attributes['schema'] }}.orders", None),
            ("FROM {%- assign s = 'x' -%} t", "assign"),
        ],
    )
    def test_is_left_for_an_unknown(self, text, name):
        found = liquid.read(text)
        assert found.liquid and found.liquid[0].name == name

    def test_around_a_filter_it_is_still_found(self):
        found = liquid.read(
            "{% if a %}x{% endif %} WHERE {% condition f %} y {% endcondition %} {{ z }}"
        )
        assert [t.name for t in found.liquid] == ["if", "endif", None]
        assert "1=1" in found.text


class TestHostile:
    @pytest.mark.parametrize(
        "text",
        [
            "{%" * 100_000,
            "{{" * 100_000,
            "{% condition f %}" * 20_000,
            "{% condition f %}" * 10_000 + "{% endcondition %}" * 10_000,
        ],
        ids=["opens", "outputs", "conditions", "nested-conditions"],
    )
    def test_the_scan_is_linear(self, text):
        start = time.perf_counter()
        liquid.read(text)
        assert time.perf_counter() - start < 2
