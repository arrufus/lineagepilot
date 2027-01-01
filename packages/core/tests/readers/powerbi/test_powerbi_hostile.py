"""Crafted Power BI files (LP-257.3.2): each is read, or what cannot be read is said, and none
raises an error the reader does not expect or takes long."""

from __future__ import annotations

import json
import time

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from powerbi_workspace import (
    SCHEMAS,
    column,
    field,
    measure,
    navigation,
    partition,
    table,
    visual,
    write_model,
    write_report,
)

from lineagepilot_core.readers.common.categories import UnknownCategory
from lineagepilot_core.readers.powerbi import dax, m, tmdl
from lineagepilot_core.readers.powerbi.m_sources import MAX_TEXT, Interpreter, Source
from lineagepilot_core.readers.powerbi.model import Model, from_tmdl
from lineagepilot_core.readers.powerbi.report import fields_of
from lineagepilot_core.readers.powerbi.scan import scan_powerbi
from lineagepilot_core.readers.powerbi.tmdl import Expression

# A type's ``function as`` takes several frames a level: before LP-257.3.2 it ran the stack out
DEEP_TYPE = "type " + "function () as " * 2000 + "number"


def interpret(text: str) -> Source:
    model = Model("Shop", "Shop.SemanticModel", "tmdl", "m.tmdl")
    return Interpreter(model).partition(Expression(text, 10), "p.tmdl")


class TestM:
    def test_nesting_the_stack_cannot_hold_is_a_limit(self):
        with pytest.raises(m.MError) as raised:
            m.parse(DEEP_TYPE)
        assert raised.value.limit and raised.value.message == "the M nests too deeply to read"

    def test_a_partition_nested_so_says_so(self):
        [unknown] = interpret(DEEP_TYPE).unknowns
        assert unknown.category is UnknownCategory.LIMIT
        assert unknown.reason == "the M cannot be read: the M nests too deeply to read"

    def test_a_text_doubled_by_each_step_is_a_limit(self):
        steps = ",\n".join(f"A{i} = A{i - 1} & A{i - 1}" for i in range(1, 41))
        text = f'let A0 = "xxxxxxxx",\n{steps},\nS = Sql.Database("s", "d", [Query=A40])\nin S'
        started = time.monotonic()
        source = interpret(text)
        assert time.monotonic() - started < 2
        [unknown] = source.unknowns
        assert unknown.category is UnknownCategory.LIMIT and not source.reads
        assert unknown.reason == f"a text the M builds with & is over {MAX_TEXT:,} characters"

    def test_a_text_under_the_cap_is_still_built(self):
        text = (
            'let A = "SELECT id ", B = A & "FROM shop.orders",\n'
            'S = Sql.Database("s", "d", [Query=B])\nin S'
        )
        assert not interpret(text).unknowns


class TestVersions:
    @pytest.mark.parametrize("level", ["²", "1" * 5000, "١٥٦٧"])
    def test_a_compatibility_level_that_is_no_number(self, level):
        files = {"d/database.tmdl": f"database\n\tcompatibilityLevel: {level}\n"}
        model = from_tmdl(
            "Shop", "Shop.SemanticModel", [(p, tmdl.parse(t)) for p, t in files.items()]
        )
        assert model.compatibility is None

    def test_a_schema_version_of_too_many_digits_is_read_as_it_is(self, tmp_path):
        orders = table("Orders", column("Amount"), partition("Orders", navigation("FCT_ORDERS")))
        write_model(tmp_path, {"Orders": orders})
        long = "9" * 5000
        page = visual(field("Orders", "Amount"))
        page["$schema"] = f"{SCHEMAS}/definition/visualContainer/{long}.0.0/schema.json"
        write_report(tmp_path, {"p": {"visuals": [page]}})
        result = scan_powerbi(tmp_path, tmp_path)
        [report] = result["reports"]
        assert report["pages"]
        assert not [u for u in result["unknowns"] if u["category"] == "format_version"]
        assert json.dumps(report)  # read, and it is JSON


class TestManyNames:
    def test_a_visual_of_thousands_of_missing_fields_is_read_in_time(self, tmp_path):
        orders = table("Orders", column("Amount"), partition("Orders", navigation("FCT_ORDERS")))
        write_model(tmp_path, {"Orders": orders})
        # Under the 4 MB a file can be, and on one page
        visuals = [
            visual(*(field("Orders", f"Gone {v} {i}") for i in range(10_000))) for v in range(5)
        ]
        write_report(tmp_path, {"p": {"visuals": visuals}})
        started = time.monotonic()
        result = scan_powerbi(tmp_path, tmp_path)
        assert time.monotonic() - started < 10
        [report] = result["reports"]
        [only] = report["pages"]
        assert len(only["unknowns"]) == 50_000 and not result["unknowns"]

    def test_a_measure_of_thousands_of_missing_names_is_read_in_time(self, tmp_path):
        tables = {
            f"T{i}": table(f"T{i}", column(f"C{i}"), partition(f"T{i}", navigation(f"T{i}")))
            for i in range(300)
        }
        names = " + ".join(f"[Gone {i}]" for i in range(5_000))
        tables["T0"] = table(
            "T0", column("C0"), measure("M", names), partition("T0", navigation("T0"))
        )
        write_model(tmp_path, tables)
        started = time.monotonic()
        result = scan_powerbi(tmp_path, tmp_path)
        assert time.monotonic() - started < 10
        [model] = result["models"]
        [found] = [c for t in model["tables"] for c in t["columns"] if c["name"] == "M"]
        assert len(found["unknowns"]) == 5_000
        assert found["unknowns"][0]["reason"] == (
            "no measure is named 'Gone 0', and no table has a column of that name"
        )


class TestAliases:
    def test_many_froms_under_many_aliases_are_read_in_time(self):
        inner = [
            {
                "From": [{"Name": f"x{i}", "Entity": "Customers"}],
                "Column": {"Expression": {"SourceRef": {"Source": "o"}}, "Property": f"C{i}"},
            }
            for i in range(20_000)
        ]
        outer = [{"Name": f"a{i}", "Entity": f"T{i}"} for i in range(20_000)]
        document = {"From": [{"Name": "o", "Entity": "Orders"}, *outer], "Select": inner}
        started = time.monotonic()
        found = fields_of(document)
        assert time.monotonic() - started < 5
        assert len(found.fields) == 20_000 and not found.problems
        assert found.fields[0].table == "Orders" and found.fields[0].name == "C0"

    def test_an_inner_alias_hides_an_outer_one_only_inside(self):
        column = {"Column": {"Expression": {"SourceRef": {"Source": "o"}}, "Property": "A"}}
        document = {
            "From": [{"Name": "o", "Entity": "Orders"}],
            "Select": [{"From": [{"Name": "o", "Entity": "Customers"}], **column}, column],
        }
        assert [f.table for f in fields_of(document).fields] == ["Customers", "Orders"]


_JSON = st.recursive(
    st.none() | st.booleans() | st.integers() | st.sampled_from(["o", "Orders", "Amount", ""]),
    lambda inner: (
        st.lists(inner, max_size=4)
        | st.dictionaries(
            st.sampled_from(
                [
                    "From",
                    "Name",
                    "Entity",
                    "Schema",
                    "Column",
                    "Measure",
                    "Expression",
                    "SourceRef",
                    "Source",
                    "Property",
                    "HierarchyLevel",
                    "Hierarchy",
                    "Level",
                    "GroupRef",
                    "GroupedColumns",
                    "PropertyVariationSource",
                ]
            ),
            inner,
            max_size=5,
        )
    ),
    max_leaves=40,
)


@settings(max_examples=300, deadline=None)
@given(_JSON)
def test_any_report_json_gives_fields_or_problems(document):
    found = fields_of(document)
    assert all(isinstance(f.table, str) and isinstance(f.name, str) for f in found.fields)
    assert all(isinstance(r, str) and isinstance(why, str) for r, why in found.problems)


_M_PIECES = list(' \t\n"#()[]{},;=&+-*/<>.@') + [
    "let",
    "in",
    "each",
    "type",
    "function",
    "as",
    "meta",
    "if",
    "then",
    "else",
    "try",
    "otherwise",
    "Source",
    'Sql.Database("s", "d")',
    "[Query=",
    '#"',
    "//",
    "/*",
    "1",
    '"x"',
]


@settings(max_examples=300, deadline=None)
@given(st.lists(st.sampled_from(_M_PIECES), max_size=120).map("".join) | st.text(max_size=200))
def test_any_m_parses_or_is_an_m_error_at_one_of_its_lines(text):
    try:
        m.parse(text)
    except m.MError as error:
        assert 1 <= error.line <= text.count("\n") + 1 + text.count("\r")


@settings(max_examples=300, deadline=None)
@given(st.lists(st.sampled_from(_M_PIECES), max_size=120).map("".join))
def test_any_partition_is_read_or_says_why(text):
    source = interpret(text)
    assert all(u.file == "p.tmdl" and u.line >= 10 for u in source.unknowns)


_TMDL_PIECES = list(" \t\n\r'\"=:`") + [
    "table ",
    "column ",
    "measure ",
    "partition ",
    "database",
    "model Model",
    "\tcompatibilityLevel: ",
    "\tsourceColumn: a",
    "\t\t",
    "expression = ",
    "```",
    "Orders",
]


@settings(max_examples=300, deadline=None)
@given(st.lists(st.sampled_from(_TMDL_PIECES), max_size=120).map("".join) | st.text(max_size=200))
def test_any_tmdl_parses_or_is_a_tmdl_error(text):
    try:
        root = tmdl.parse(text)
    except tmdl.TmdlError as error:
        assert error.line >= 1
    else:
        from_tmdl("Shop", "Shop.SemanticModel", [("d/model.tmdl", root)])


_DAX_PIECES = list(" \t\n'\"[](),.=+-*/") + [
    "SUM(",
    "Orders",
    "'Order Lines'",
    "[Amount]",
    "VAR x = ",
    "RETURN ",
    "/*",
    "*/",
    "--",
    "//",
]


@settings(max_examples=300, deadline=None)
@given(st.lists(st.sampled_from(_DAX_PIECES), max_size=120).map("".join) | st.text(max_size=200))
def test_any_dax_is_names_or_a_dax_error(text):
    try:
        found = dax.names(text)
    except dax.DaxError:
        return
    assert all(isinstance(t, str) and isinstance(n, str) for t, n, _ in found.qualified)
