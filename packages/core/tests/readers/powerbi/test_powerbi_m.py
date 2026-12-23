"""Power Query M, parsed and never evaluated (task 9.6)."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.powerbi import m
from lineagepilot_core.readers.powerbi.m import (
    Binary,
    Call,
    FieldOf,
    Ident,
    Item,
    Let,
    ListOf,
    Literal,
    MError,
    Meta,
    Other,
    Record,
    Text,
    decode_text,
    parse,
)

SNOWFLAKE = """let
    Source = Snowflake.Databases("x.snowflakecomputing.com", "WH", [Implementation="2.0"]),
    SHOP_DB_Database = Source{[Name="SHOP_DB",Kind="Database"]}[Data],
    #"Renamed Columns" = Table.RenameColumns(SHOP_DB_Database,{{"A", "B"}})
in
    #"Renamed Columns"
"""


class TestExpressions:
    def test_a_let_has_its_steps_by_name_and_line(self):
        tree = parse(SNOWFLAKE)
        assert isinstance(tree, Let)
        assert [(name, line) for name, _, line in tree.steps] == [
            ("Source", 2),
            ("SHOP_DB_Database", 3),
            ("Renamed Columns", 4),
        ]
        assert tree.body == Ident("Renamed Columns", 6)

    def test_calls_records_items_and_fields(self):
        tree = parse(SNOWFLAKE)
        assert isinstance(tree, Let)
        source = tree.steps[0][1]
        assert isinstance(source, Call) and source.function == Ident("Snowflake.Databases", 2)
        assert source.args[0] == Text("x.snowflakecomputing.com", 2)
        options = source.args[2]
        assert isinstance(options, Record) and options.get("Implementation") == Text("2.0", 2)
        assert options.get("Missing") is None
        navigation = tree.steps[1][1]
        assert isinstance(navigation, FieldOf) and navigation.name == "Data"
        assert isinstance(navigation.target, Item)
        selector = navigation.target.selector
        assert isinstance(selector, Record)
        assert [k for k, _ in selector.fields] == ["Name", "Kind"]
        rename = tree.steps[2][1]
        assert isinstance(rename, Call)
        pairs = rename.args[1]
        assert isinstance(pairs, ListOf) and isinstance(pairs.items[0], ListOf)

    def test_text_escapes_and_quotes(self):
        assert decode_text('"a ""b"" c"') == 'a "b" c'
        assert decode_text('"x#(lf)y#(cr,lf)z#(tab)#(#)(#(0041)#(0001F600)"') == (
            "x\ny\r\nz\t#(A\U0001f600"
        )
        # An escape that is not one is kept as written
        assert decode_text('"#(nope)"') == "#(nope)"
        assert decode_text('"#(lf,nope)"') == "#(lf,nope)"
        assert decode_text('"#(FFFFFFFF)"') == "#(FFFFFFFF)"
        assert parse('"select 1#(lf)from t"') == Text("select 1\nfrom t", 1)

    def test_comments_are_skipped_and_lines_still_counted(self):
        tree = parse("// one\n/* two\nthree */ let a = 1 // four\nin\n  a")
        assert isinstance(tree, Let) and tree.steps[0][2] == 3
        assert tree.body == Ident("a", 5)

    def test_parameters_are_values_with_meta(self):
        tree = parse('"ShopPlanning" meta [IsParameterQuery=true, Type="Text"]')
        assert isinstance(tree, Meta) and tree.value == Text("ShopPlanning", 1)
        assert isinstance(tree.meta, Record)
        assert tree.meta.get("IsParameterQuery") == Literal("true", 1)

    def test_operators_by_precedence(self):
        tree = parse('"a" & "b" & c = d or e and not f')
        assert isinstance(tree, Binary) and tree.op == "or"
        left = tree.left
        assert isinstance(left, Binary) and left.op == "="
        assert isinstance(left.left, Binary) and left.left.op == "&"
        assert isinstance(left.left.left, Binary) and left.left.left.op == "&"
        right = tree.right
        assert isinstance(right, Binary) and right.op == "and"
        assert isinstance(right.right, Other) and right.right.kind == "unary"
        assert isinstance(parse("a ?? b * -c"), Binary)

    def test_what_is_not_looked_inside(self):
        assert isinstance(parse("each [Amount] > 0"), Other)
        assert parse("(x) => x").kind == "function"  # type: ignore[union-attr]
        assert parse("(x as text) as number => 1").kind == "function"  # type: ignore[union-attr]
        assert parse("if a then b else c").kind == "if"  # type: ignore[union-attr]
        assert parse("try a otherwise b").kind == "try"  # type: ignore[union-attr]
        assert parse("try a catch (e) => b").kind == "try"  # type: ignore[union-attr]
        assert parse("try a").kind == "try"  # type: ignore[union-attr]
        assert parse('error "x"').kind == "error"  # type: ignore[union-attr]
        assert parse("type table [A = text, B = number]").kind == "type"  # type: ignore[union-attr]
        assert parse("type nullable text").kind == "type"  # type: ignore[union-attr]
        assert parse("type {text}").kind == "type"  # type: ignore[union-attr]
        assert parse("type function (x as text) as text").kind == "type"  # type: ignore[union-attr]
        assert parse("type [A = text]").kind == "type"  # type: ignore[union-attr]
        assert isinstance(parse("x as nullable number"), Binary)
        assert parse("t[[A], [B]]").kind == "projection"  # type: ignore[union-attr]
        assert parse("[[A], [B]]").kind == "projection"  # type: ignore[union-attr]
        assert parse("[Amount]?") == Other("field", 1, [Text("Amount", 1)])
        assert parse('[#"Base Line"]') == Other("field", 1, [Text("Base Line", 1)])

    def test_lists_ranges_hash_words_and_scoping(self):
        tree = parse("{1..3, 5}")
        assert isinstance(tree, ListOf) and tree.items[0].kind == "range"  # type: ignore[union-attr]
        assert parse("{}") == ListOf([], 1)
        assert parse("[]") == Record([], 1)
        call = parse('#table({"A"}, {{1}})')
        assert isinstance(call, Call) and call.function == Ident("#table", 1)
        assert parse("@f") == Ident("f", 1)
        assert parse("true") == Literal("true", 1)
        assert parse("0x1F") == Literal("0x1F", 1)
        assert parse("f()") == Call(Ident("f", 1), [], 1)
        assert isinstance(parse("t{0}?"), Item)
        assert isinstance(parse("t[A]?"), FieldOf)
        # A step may be the value of another let, and a let the operand of an operator
        assert isinstance(parse("let a = let b = 1 in b in a"), Let)
        assert isinstance(parse("1 + let a = 1 in a"), Binary)
        assert isinstance(parse("(1)"), Literal)

    def test_field_names_are_generalized_identifiers(self):
        tree = parse('[Base Line = 1, #"Odd ""name""" = 2, Column1.1 = 3]')
        assert isinstance(tree, Record)
        assert [k for k, _ in tree.fields] == ["Base Line", 'Odd "name"', "Column1.1"]
        access = parse("t[Base Line]")
        assert isinstance(access, FieldOf) and access.name == "Base Line"


class TestFaults:
    @pytest.mark.parametrize(
        ("text", "message", "line"),
        [
            ('let a = "x\n in a', "a text is not closed", 1),
            ("let a = 1 /* x", "a comment is not closed", 1),
            ("f(1", "'(' is not closed", 1),
            ("f(1]", "']' closes nothing", 1),
            ("\n)", "')' closes nothing", 2),
            ("let = 1 in a", "a let step has no name", 1),
            ("let a = 1 b", "expected 'in'", 1),
            ("a b", "unexpected 'b'", 1),
            ("if a then b", "expected 'else'", 1),
            ("in", "unexpected 'in'", 1),
            ("[a b = 1", "is not closed", 1),
            ("t[]", "a field has no name", 1),
            ('[a "b" = 1]', "a field's name cannot hold", 1),
            ("`", "'`' is not M", 1),
            ("f(1, )", "unexpected", 1),
            ("[a = 1 b = 2]", "expected ']'", 1),
            ("t{1", "is not closed", 1),
            ("(1, 2)", "expected ')'", 1),
            ("{1 2}", "expected '}'", 1),
        ],
    )
    def test_each_fault_is_at_its_line(self, text, message, line):
        with pytest.raises(MError) as raised:
            parse(text)
        assert message in raised.value.message and raised.value.line == line
        assert not raised.value.limit

    def test_the_caps(self, monkeypatch):
        with pytest.raises(MError) as raised:
            parse("x" * (m.MAX_CHARS + 1))
        assert raised.value.limit
        monkeypatch.setattr(m, "MAX_TOKENS", 10)
        with pytest.raises(MError) as raised:
            parse("{" + ", ".join(["1"] * 10) + "}")
        assert raised.value.limit
        monkeypatch.setattr(m, "MAX_TOKENS", 300_000)
        with pytest.raises(MError) as raised:
            parse("(" * (m.MAX_DEPTH + 1) + "1" + ")" * (m.MAX_DEPTH + 1))
        assert raised.value.limit and "nests deeper" in raised.value.message

    def test_many_unclosed_comments_are_found_in_linear_time(self):
        with pytest.raises(MError, match="a comment is not closed"):
            parse("/*" * 200_000)

    def test_a_long_chain_of_operators_does_not_recurse(self):
        assert isinstance(parse(" & ".join(['"a"'] * 20_000)), Binary)
        assert isinstance(parse("-" * 20_000 + "1"), Other)
        assert parse("@" * 20_000 + "x") == Ident("x", 1)
