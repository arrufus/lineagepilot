"""The bounded LookML parser (task 9.1): its grammar, lines, caps, and the hostile inputs that
lkml 1.3.7 hangs on or misreads. ``test_lookml_conformance.py`` holds it to lkml on valid LookML."""

from __future__ import annotations

import time

import pytest
from hypothesis import given
from hypothesis import strategies as st

from lineagepilot_core.readers.looker import lookml
from lineagepilot_core.readers.looker.lookml import (
    EXPRESSION,
    LITERAL,
    MAX_DEPTH,
    MAX_TEXT,
    MAX_VALUE,
    QUOTED,
    Block,
    ListValue,
    LookMLError,
    Pair,
    Value,
    parse,
)

VIEW = """\
view: orders {
  sql_table_name: analytics.orders ;;
  dimension: id {
    primary_key: yes
    type: number
    sql: ${TABLE}.id ;;
  }
  measure: total {
    type: sum
    label: "Total"
    filters: [status: "complete", region: -emea]
  }
}
"""


def error(text: str) -> LookMLError:
    with pytest.raises(LookMLError) as raised:
        parse(text)
    return raised.value


# The grammar


def test_a_view_reads_as_blocks_pairs_and_lists():
    (view,) = parse(VIEW)
    assert view == Block(
        "view",
        1,
        "orders",
        (
            Pair("sql_table_name", 2, Value("analytics.orders", 2, EXPRESSION)),
            Block(
                "dimension",
                3,
                "id",
                (
                    Pair("primary_key", 4, Value("yes", 4, LITERAL)),
                    Pair("type", 5, Value("number", 5, LITERAL)),
                    Pair("sql", 6, Value("${TABLE}.id", 6, EXPRESSION)),
                ),
            ),
            Block(
                "measure",
                8,
                "total",
                (
                    Pair("type", 9, Value("sum", 9, LITERAL)),
                    Pair("label", 10, Value("Total", 10, QUOTED)),
                    ListValue(
                        "filters",
                        11,
                        (
                            Pair("status", 11, Value("complete", 11, QUOTED)),
                            Pair("region", 11, Value("-emea", 11, LITERAL)),
                        ),
                    ),
                ),
            ),
        ),
    )


def test_a_block_may_have_no_name_and_a_refinement_keeps_its_plus():
    derived, refined = parse("derived_table: { sql: SELECT 1 ;; }\nview: +orders {}\n")
    assert derived.name is None and derived.key == "derived_table"
    assert refined == Block("view", 2, "+orders", ())


@pytest.mark.parametrize(
    "text, items",
    [
        ("a: []", ()),
        ("a: [ ]", ()),
        ("a: [x, y]", (Value("x", 1, LITERAL), Value("y", 1, LITERAL))),
        ("a: [, x, y]", (Value("x", 1, LITERAL), Value("y", 1, LITERAL))),
        ("a: [x, y,]", (Value("x", 1, LITERAL), Value("y", 1, LITERAL))),
        ('a: ["x y", z]', (Value("x y", 1, QUOTED), Value("z", 1, LITERAL))),
        ("a: [- 5, -6]", (Value("-5", 1, LITERAL), Value("-6", 1, LITERAL))),
        ("a: [x,\n  # a comment\n  y]", (Value("x", 1, LITERAL), Value("y", 3, LITERAL))),
        (
            'a: [k: "v", sql: x ;;]',
            (Pair("k", 1, Value("v", 1, QUOTED)), Pair("sql", 1, Value("x", 1, EXPRESSION))),
        ),
    ],
)
def test_lists(text, items):
    assert parse(text) == (ListValue("a", 1, items),)


@pytest.mark.parametrize(
    "text, reason",
    [
        ("a: [,]", "expected a value, found ']'"),
        ("a: [x y]", "expected ',' or ']', found 'y'"),
        ("a: [x, k: v]", "expected ',' or ']', found ':'"),
        ("a: [k: v, x]", "expected ':' after 'x', found ']'"),
        ("a: [x", "expected ',' or ']', found the end of the file"),
        ("a: [{}]", "expected a value, found '{'"),
        ('a: ["x" "y"]', "expected ',' or ']', found a quoted string"),
        ('a: [k: v, "x"]', "expected a key, found a quoted string"),
    ],
)
def test_lists_that_are_not(text, reason):
    assert error(text).reason == reason


@pytest.mark.parametrize("key", sorted(lookml.EXPRESSION_KEYS))
def test_each_expression_key_runs_to_the_double_semicolon(key):
    (pair,) = parse(f"{key}: a; b {{ c }} # d\n e ;;")
    assert pair == Pair(key, 1, Value("a; b { c } # d\n e", 1, EXPRESSION))


@pytest.mark.parametrize("text", ["sql_x: y", "my_sql: y", "sqlx: y"])
def test_other_keys_that_start_like_sql_are_not_expressions(text):
    (pair,) = parse(text)
    assert pair.value.kind == LITERAL


def test_an_expression_key_may_have_space_before_its_colon():
    """lkml cannot read this; Looker's reference never writes it, but it is not ambiguous."""
    assert parse("sql : x ;;") == (Pair("sql", 1, Value("x", 1, EXPRESSION)),)
    assert parse("sql\n  : x ;;") == (Pair("sql", 1, Value("x", 2, EXPRESSION)),)


def test_an_expression_ends_at_the_first_double_semicolon_even_in_a_sql_string():
    """As Looker reads it: the rest is then not LookML."""
    assert error("sql: SELECT ';;' AS x ;;").reason == "expected ':' after \"'\", found 'AS'"


def test_a_dash_and_a_spaced_literal_are_one_literal_as_lkml_reads_them():
    assert parse("a: - 5") == (Pair("a", 1, Value("-5", 1, LITERAL)),)
    assert parse("a: -\n  # c\n  5") == (Pair("a", 1, Value("-5", 1, LITERAL)),)
    assert parse("a: -") == (Pair("a", 1, Value("-", 1, LITERAL)),)
    assert parse("a: - {}") == (Block("a", 1, "-", ()),)
    assert error("a: - }").reason == "expected a literal after '-', found '}'"


def test_more_than_one_colon_and_space_before_a_colon():
    assert parse("a:: b\nc : d") == (
        Pair("a", 1, Value("b", 1, LITERAL)),
        Pair("c", 2, Value("d", 2, LITERAL)),
    )


def test_literals_hold_what_lkml_lets_them():
    items = parse('a: string;\nb: x#y\nc: a"b\nd: a[b\ne: 100%\nf: ñame\n')
    assert [i.value.text for i in items] == ["string;", "x#y", 'a"b', "a[b", "100%", "ñame"]


def test_quoted_strings_are_kept_as_written():
    (pair,) = parse(r'a: "say \"hi\", a \\ and {} [] ;; # too"')
    assert pair.value == Value(r"say \"hi\", a \\ and {} [] ;; # too", 1, QUOTED)


def test_comments():
    text = "# top\nview: v { # after a brace\n  a: b # after a value\n  # alone\n}\n# end"
    assert parse(text) == (Block("view", 2, "v", (Pair("a", 3, Value("b", 3, LITERAL)),)),)


def test_liquid_is_kept_in_the_sql():
    (pair,) = parse("sql: {% if x._is_selected %} a {% else %} b {% endif %} ;;")
    assert pair.value.text == "{% if x._is_selected %} a {% else %} b {% endif %}"


def test_a_key_twice_in_a_block_is_kept_twice_in_order():
    """lkml raises KeyError here; which one Looker uses is the reader's question."""
    (block,) = parse("dimension: d {\n  sql: a ;;\n  sql: b ;;\n}")
    assert [p.value.text for p in block.items] == ["a", "b"]


def test_an_empty_file_and_a_file_of_comments_have_no_items():
    assert parse("") == () and parse("# a\n\n# b\n") == ()


# Lines


def test_a_multiline_value_has_the_line_of_its_first_character():
    text = 'a: b\nlabel: "one\ntwo"\nsql:\n\n   SELECT 1\n   FROM t\n  ;;\nnext: x\n'
    label, sql, after = parse(text)[1:]
    assert (label.line, label.value.line) == (2, 2)
    assert (sql.line, sql.value.line, sql.value.text) == (4, 6, "SELECT 1\n   FROM t")
    assert after.line == 9


def test_the_line_of_anything_inside_sql_is_its_first_line_plus_the_newlines_before_it():
    text = (
        "view: v {\n  derived_table: {\n    sql: SELECT a\n      FROM t\n"
        "      WHERE {% if x %} 1 {% endif %} ;;\n  }\n}"
    )
    sql = parse(text)[0].items[0].items[0].value
    offset = sql.text[: sql.text.index("{% if")].count("\n")
    assert sql.line + offset == 5


def test_an_empty_expression():
    assert parse("sql: ;;\nhtml:\n\n;;\nx: y") == (
        Pair("sql", 1, Value("", 1, EXPRESSION)),
        Pair("html", 2, Value("", 4, EXPRESSION)),
        Pair("x", 5, Value("y", 5, LITERAL)),
    )


@pytest.mark.parametrize("newline", ["\r\n", "\r"])
def test_crlf_and_cr_read_as_lf(newline):
    """lkml cannot read either: it makes the CR part of a literal."""
    assert parse(VIEW.replace("\n", newline)) == parse(VIEW)


def test_a_byte_order_mark_is_skipped():
    assert parse("﻿" + VIEW) == parse(VIEW)


# Hostile and broken input: each is an error at its line, never a hang or a silent cut


@pytest.mark.parametrize(
    "text, line",
    [
        ("view: v { }\n;\n", 2),  # hangs lkml 1.3.7 (its issue #91)
        ("view: v { }\n;", 2),
        ("sql: x ;;;", 1),
        ("view: v {\n  dimension: d {\n    sql: x ;; ;\n  }\n}", 3),
        ("a: [x, ;]", 1),
    ],
)
def test_a_lone_semicolon_is_an_error_at_its_line(text, line):
    raised = error(text)
    assert (raised.reason, raised.line, raised.limit) == (
        "a lone ';' (LookML ends SQL with ';;')",
        line,
        False,
    )


def test_a_semicolon_inside_a_literal_is_part_of_it():
    """lkml reads ``type: string;`` as the literal ``string;``, and so does this parser."""
    assert parse("type: string;")[0].value.text == "string;"


def test_a_brace_that_closes_nothing_is_an_error_not_the_end_of_the_file():
    """lkml stops at it, silently dropping the views after it."""
    raised = error("view: a { }\n}\nview: b { }\n")
    assert (raised.reason, raised.line) == ("this '}' closes no block", 2)


@pytest.mark.parametrize(
    "text, line", [("view: v {\0 }", 1), ("\0view: v { }", 1), ("a: b\r\nc: d\0", 2)]
)
def test_a_nul_character_is_an_error_not_the_end_of_the_file(text, line):
    """lkml takes NUL for the end of the text: with one at the start, a file reads as empty."""
    raised = error(text)
    assert (raised.reason, raised.line) == ("the file holds a NUL character", line)


@pytest.mark.parametrize(
    "text, reason, line",
    [
        ("view: v {\n  dimension: d {\n", "the block 'dimension' is never closed", 2),
        (
            "view: v {\n  dimension: d {\n    sql: ${TABLE}.d\n  }\n}\n",
            "the value of 'sql' never ends with ';;'",
            3,
        ),
        ('view: v {\n  label: "oops\n}\n', "a string starts here and is never closed", 2),
        ('a: "x\\', "a string starts here and is never closed", 1),
        ("type: string ;;", "expected a key, found ';;'", 1),
        ("view: v {\n  a\n}", "expected ':' after 'a', found '}'", 3),
        ("view: v {\n  a: }\n", "expected a value for 'a', found '}'", 2),
        ('dimension: "quoted name" { }', "expected a key, found '{'", 1),
        ("{ a: b }", "expected a key, found '{'", 1),
        ("a: b ]", "expected a key, found ']'", 1),
        ("type: sql: x ;;", "expected a value for 'type', found 'sql'", 1),
        (
            "- dashboard: overview\n  title: Overview\n",
            "expected ':' after '-', found 'dashboard'",
            1,
        ),
    ],
)
def test_broken_lookml_is_an_error_at_the_line_that_causes_it(text, reason, line):
    raised = error(text)
    assert (raised.reason, raised.line, raised.limit) == (reason, line, False)


def test_an_error_quotes_at_most_forty_characters_of_the_source():
    raised = error("view: v {\n  " + "x" * 500 + "\n}")
    assert raised.reason == "expected ':' after '" + "x" * 40 + "…', found '}'"


# The caps


def test_blocks_may_nest_to_the_cap_and_no_deeper():
    def nested(depth: int) -> str:
        return "a: {\n" * depth + "b: c\n" + "}\n" * depth

    deepest = parse(nested(MAX_DEPTH))[0]
    for _ in range(MAX_DEPTH - 1):
        deepest = deepest.items[0]
    assert deepest.items == (Pair("b", MAX_DEPTH + 1, Value("c", MAX_DEPTH + 1, LITERAL)),)
    raised = error(nested(MAX_DEPTH + 1))
    assert (raised.line, raised.limit) == (MAX_DEPTH + 1, True)


def test_nesting_far_past_the_cap_is_the_cap_not_a_recursion_error():
    """lkml raises RecursionError at about 248 levels."""
    for text in ("a: {" * 100_000, "a: {" * 100_000 + "}" * 100_000):
        raised = error(text)
        assert raised.limit and raised.reason == f"blocks nest more than {MAX_DEPTH} deep"


# The long text is made inside the test. As a parameter it would be in the test's ID, which pytest
# puts in an environment variable: on Windows that fails past 32,767 characters.
@pytest.mark.parametrize(
    "before, after",
    [("a: ", ""), ('a: "', '"'), ("sql: ", " ;;"), ("", ": y")],
)
def test_a_value_or_key_over_the_cap_is_a_limit(before, after):
    raised = error(before + "x" * (MAX_VALUE + 1) + after)
    assert raised.limit and raised.reason == f"a value is over {MAX_VALUE:,} characters"


def test_a_value_at_the_cap_is_read():
    assert len(parse("a: " + "x" * MAX_VALUE)[0].value.text) == MAX_VALUE


def test_text_over_the_cap_is_a_limit():
    raised = error("a: b\n" * (MAX_TEXT // 5 + 1))
    assert (raised.line, raised.limit) == (1, True)


@pytest.mark.parametrize(
    "unit",
    ["a: b\n", "a: {}\n", "# comment\n", " \n"],
)
def test_two_megabytes_of_the_slowest_input_parse_in_seconds(unit):
    """Measured with scripts/lookml_budget.py at about 1.3 s on Python 3.10; lkml takes 8.7 s.
    The bound is loose, for slow CI machines and coverage: it catches anything worse than linear."""
    text = unit * ((MAX_TEXT - 1) // len(unit))
    start = time.perf_counter()
    parse(text)
    assert time.perf_counter() - start < 30


# Anything at all


_PIECES = list(' \t\n\r\0\ufeff:{}[],;"#\\-+$%ñ') + [
    "a",
    "sql",
    "sql:",
    ";;",
    "html:",
    "a: b",
    "a: {",
]


@given(st.lists(st.sampled_from(_PIECES), max_size=200).map("".join) | st.text(max_size=200))
def test_any_text_is_items_or_a_lookml_error_at_one_of_its_lines(text):
    """Every character but NUL starts a token, so the tokenizer never skips one, and every token
    either fits the grammar or raises. Nothing else is ever raised."""
    lines = text.replace("\r\n", "\n").replace("\r", "\n").count("\n") + 1
    try:
        items = parse(text)
    except LookMLError as raised:
        assert 1 <= raised.line <= lines
        return
    stack = list(items)
    while stack:
        item = stack.pop()
        assert 1 <= item.line <= lines
        stack.extend(getattr(item, "items", ()))
