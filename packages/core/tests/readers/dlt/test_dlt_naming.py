"""dlt's naming conventions as the reader ports them (task 11.4, D-aa): each one's rules, as its
module in ``dlt/common/normalizers/naming/`` writes them at the pin, and dlt's shortening of a
name that is longer than its destination takes."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.dlt import destinations, naming

NAMES = [
    "CamelCase",
    "Event Value",
    "1st table",
    "a+b-c*d@e|f",
    "trailing__",
    "  spaced  ",
    'Orders"Q',
    "x▶y",
    "_private",
    "ÄÖü",
]


@pytest.mark.parametrize(
    "convention, expected",
    [
        # Reduces the alphabet, breaks camel case, lowercases, and turns trailing _ into x
        (
            "snake_case",
            ["camel_case", "event_value", "_1st_table", "axb_cxdaelf", "trailingxx", "spaced",
             "orders_q", "x_y", "_private", "x"],
        ),
        # Keeps every character but new lines and double quotes, and collapses runs of _
        (
            "duck_case",
            ["CamelCase", "Event Value", "1st table", "a+b-c*d@e|f", "trailing_", "spaced",
             "Orders_Q", "x▶y", "_private", "ÄÖü"],
        ),
        # Only quotes, new lines and its own separator change
        (
            "direct",
            ["CamelCase", "Event Value", "1st table", "a+b-c*d@e|f", "trailing__", "spaced",
             "Orders_Q", "x_y", "_private", "ÄÖü"],
        ),
        # Letters, digits and _, with trailing _ dropped; the second lowercased
        (
            "sql_cs_v1",
            ["CamelCase", "Event_Value", "_1st_table", "a_b_c_d_e_f", "trailing", "spaced",
             "Orders_Q", "x_y", "_private", "_"],
        ),
        (
            "sql_ci_v1",
            ["camelcase", "event_value", "_1st_table", "a_b_c_d_e_f", "trailing", "spaced",
             "orders_q", "x_y", "_private", "_"],
        ),
        # Snake case, with no leading _ on a table's name
        (
            "s3_tables",
            ["camel_case", "event_value", "1st_table", "axb_cxdaelf", "trailingxx", "spaced",
             "orders_q", "x_y", "private", "x"],
        ),
    ],
)  # fmt: skip
def test_each_convention_names_a_table_as_dlt_does(convention, expected):
    made = naming.naming(convention, None)
    assert [made.normalize_table_identifier(name) for name in NAMES] == expected


@pytest.mark.parametrize(
    "convention, sensitive",
    [
        ("snake_case", False),
        ("duck_case", True),
        ("direct", True),
        ("sql_cs_v1", True),
        ("sql_ci_v1", False),
        ("s3_tables", False),
    ],
)
def test_which_conventions_are_case_sensitive(convention, sensitive):
    assert naming.naming(convention, None).is_case_sensitive is sensitive


def test_a_blank_name_is_none_where_dlt_raises():
    assert naming.naming("snake_case", None).normalize_table_identifier("   ") is None
    assert naming.naming("snake_case", None).normalize_tables_path("  ") is None


class TestPaths:
    """A child table's name is its parent's and its own, each normalised, between the
    convention's separator, ``__`` for every one of dlt's but ``direct``'s ``▶``."""

    def test_each_part_is_normalised_and_joined(self):
        snake = naming.naming("snake_case", None)
        assert snake.normalize_tables_path("Orders__LineItems") == "orders__line_items"
        assert snake.make_path("orders", "", "items") == "orders__items"
        assert snake.break_path("orders____items") == ["orders", "items"]

    def test_direct_has_its_own_separator(self):
        direct = naming.naming("direct", None)
        assert direct.PATH_SEPARATOR == "▶"
        assert direct.normalize_tables_path("Orders▶Items") == "Orders▶Items"


class TestShortening:
    """``naming.py``'s ``shorten_identifier``: a name over the destination's length keeps its
    start and its end around a tag from the name as it was given."""

    LONG = "a_very_long_resource_name_that_goes_on_" * 3

    def test_a_long_name_is_shortened_around_its_tag(self):
        snake = naming.naming("snake_case", 63)
        made = snake.normalize_tables_path(self.LONG)
        # shake_128 of the name, 4 bytes, in base 64 with / and + as a and b, lowercased
        assert naming._compute_tag(self.LONG, 0.001) == "sqjbuw"
        assert made == "a_very_long_resource_name_thasqjbuw_resource_name_that_goes_onx"
        assert len(made) == 63

    def test_a_name_that_fits_is_kept(self):
        assert naming.naming("snake_case", 63).normalize_tables_path("raw_orders") == "raw_orders"
        assert naming.shorten_identifier("abc", "abc", None) == "abc"

    def test_an_odd_length_keeps_one_more_at_the_start(self):
        assert naming._trim_and_tag("abcdefghij", "tag", 8) == "abctagij"

    def test_s3_tables_takes_255_at_most(self):
        assert naming.naming("s3_tables", None).max_length == 255
        assert naming.naming("s3_tables", 200).max_length == 200
        assert naming.naming("s3_tables", 300) is None  # dlt raises


@pytest.mark.parametrize(
    "reference, name",
    [
        ("snake_case", "snake_case"),
        ("dlt.common.normalizers.naming.sql_ci_v1", "sql_ci_v1"),
        (" direct ", "direct"),
        ("my_project.naming", None),
        ("dlt.common.normalizers.naming.unknown", None),
    ],
)
def test_a_convention_is_named_by_its_name_or_its_module(reference, name):
    assert naming.convention_name(reference) == name


class TestDestinations:
    """Each destination's capabilities as its factory in ``dlt/destinations/impl/`` sets them:
    the longest name it takes, its own convention, and whether it has tables."""

    @pytest.mark.parametrize(
        "reference, length, convention, tables",
        [
            ("duckdb", 65536, "snake_case", True),
            ("postgres", 63, "snake_case", True),
            ("snowflake", 255, "snake_case", True),
            ("bigquery", 300, "snake_case", True),
            ("dlt.destinations.redshift", 127, "snake_case", True),
            ("filesystem", 65536, "snake_case", False),
            ("destination", 65536, "direct", False),
        ],
    )
    def test_a_destination_s_capabilities(self, reference, length, convention, tables):
        found = destinations.destination(reference)
        assert (found.max_length, found.naming, found.tables, found.known) == (
            length,
            convention,
            tables,
            True,
        )

    def test_one_dlt_does_not_have_is_not_known(self):
        found = destinations.destination("my_warehouse")
        assert (found.name, found.max_length, found.known) == ("my_warehouse", None, False)
