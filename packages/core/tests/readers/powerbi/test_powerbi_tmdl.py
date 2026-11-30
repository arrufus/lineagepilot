"""The line-oriented TMDL reader (task 9.6)."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.powerbi import tmdl
from lineagepilot_core.readers.powerbi.tmdl import TmdlError, parse

TABLE = "\n".join(
    [
        "table 'Sales Targets'",
        "\tlineageTag: d4dec310",
        "",
        "\t/// The target",
        "\tmeasure 'Total ''Target''' = SUM('Sales Targets'[Target Amount])",
        '\t\tformatString: "0.0 ""x"""',
        "\t\tisHidden",
        "",
        "\tmeasure Multi =",
        "\t\t\tVAR a = 1",
        "",
        "\t\t\tRETURN",
        "\t\t\t    a",
        "",
        "\t\tdisplayFolder: Main",
        "",
        "\tcolumn Region",
        "\t\tdataType: string",
        "\t\tsourceColumn: Region",
        "",
        "\tpartition 'Sales Targets' = m",
        "\t\tmode: import",
        "\t\tsource =",
        "\t\t\t\tlet",
        "\t\t\t\t    Source = 1",
        "\t\t\t\tin",
        "\t\t\t\t    Source",
        "",
        "\tannotation PBI_ResultType = Table",
        "",
    ]
)


class TestObjects:
    def test_a_table_its_children_and_their_properties(self):
        root = parse(TABLE)
        [table] = root.children
        assert (table.type, table.name, table.line) == ("table", "Sales Targets", 1)
        assert table.property("lineageTag") == "d4dec310"
        total, multi = table.of_type("measure")
        assert total.name == "Total 'Target'" and total.line == 5
        assert total.default is not None
        assert total.default.text == "SUM('Sales Targets'[Target Amount])"
        assert total.default.line == 5
        assert total.property("formatString") == '0.0 "x"'
        assert total.property("isHidden") == "true"
        assert multi.default is not None and multi.default.line == 10
        assert multi.default.text == "VAR a = 1\n\nRETURN\n    a"
        assert multi.property("displayfolder") == "Main"
        [column] = table.of_type("column")
        assert column.property("sourceColumn") == "Region" and column.default is None
        [partition] = table.of_type("partition")
        assert partition.default is not None and partition.default.text == "m"
        source = partition.expressions["source"]
        assert source.text == "let\n    Source = 1\nin\n    Source" and source.line == 24
        assert partition.property("mode") == "import"
        [annotation] = table.of_type("annotation")
        assert annotation.default is not None and annotation.default.text == "Table"
        assert table.property("missing") is None

    def test_a_fenced_expression_is_read_verbatim(self):
        root = parse(
            "table T\n\tmeasure Margin = ```\n\t\t\tSUMX ( \n\t\t\t    Sales\n\n\t\t\t)\n"
            "\t\t\t```\n"
            "\t\tformatString: 0\n"
        )
        [measure] = root.children[0].children
        assert measure.default is not None
        assert measure.default.text == "SUMX ( \n    Sales\n\n)" and measure.default.line == 3
        assert measure.property("formatString") == "0"

    def test_a_single_line_expression_may_go_on_deeper(self):
        root = parse("table T\n\tmeasure X = SUM(\n\t\t\tT[A])\n\t\tformatString: 0\n")
        [measure] = root.children[0].children
        assert measure.default is not None and measure.default.text == "SUM(\nT[A])"

    def test_shared_expressions_at_the_top(self):
        root = parse(
            'expression Server = "srv" meta [IsParameterQuery=true]\n\tlineageTag: x\n\n'
            "expression RAW-Sales =\n\t\tlet\n\t\t    S = 1\n\t\tin\n\t\t    S\n"
            "\tqueryGroup: 'Raw'\n"
        )
        server, raw = root.children
        assert server.default is not None
        assert server.default.text == '"srv" meta [IsParameterQuery=true]'
        assert raw.name == "RAW-Sales" and raw.default is not None
        assert (
            raw.default.text == "let\n    S = 1\nin\n    S"
            and raw.property("queryGroup") == "'Raw'"
        )

    def test_refs_descriptions_bom_crlf_and_spaces(self):
        root = parse("﻿model Model\r\n\tculture: en-US\r\n\r\nref table Orders\rref culture en-US\n")
        [model] = root.children
        assert model.property("culture") == "en-US"
        spaced = parse("table T\n    column A\n        sourceColumn: a\n")
        [column] = spaced.children[0].children
        assert column.property("sourceColumn") == "a"

    def test_an_object_with_no_name_holds_properties(self):
        root = parse(
            "table T\n\tpartition P = entity\n\t\tsource\n\t\t\tentityName: Sales\n"
            "\t\t\texpressionSource: 'DirectQuery to AS'\n"
        )
        [partition] = root.children[0].children
        [source] = partition.of_type("source")
        assert source.property("entityName") == "Sales"
        assert partition.property("source") == "true"


class TestFaults:
    @pytest.mark.parametrize(
        ("text", "message", "line"),
        [
            ("table T\n\tcolumn 'A\n", "a name's quote is not closed", 2),
            ("table T\n\tcolumn Order ID\n", "is not a TMDL declaration", 2),
            ("table T\n\tmeasure X = ```\n\t\t\tSUM(1)\n", "fence is not closed", 2),
            ("table T\n\tcolumn ''\n", "an object has an empty name", 2),
            ("table T\n\t'odd' line\n", "is not a TMDL line", 2),
            ("table T\n\0", "a NUL character", 2),
        ],
    )
    def test_each_fault_is_at_its_line(self, text, message, line):
        with pytest.raises(TmdlError) as raised:
            parse(text)
        assert message in raised.value.message and raised.value.line == line
        assert not raised.value.limit

    def test_the_caps(self, monkeypatch):
        deep = "".join("\t" * level + f"level L{level}\n" for level in range(tmdl.MAX_DEPTH + 2))
        with pytest.raises(TmdlError) as raised:
            parse(deep)
        assert raised.value.limit and raised.value.line == tmdl.MAX_DEPTH + 2
        monkeypatch.setattr(tmdl, "MAX_VALUE", 10)
        for text in (
            "table T\n\tmeasure X = " + "1" * 11 + "\n",
            "table T\n\tmeasure X =\n\t\t\t" + "1" * 11 + "\n",
            "table T\n\tmeasure X = ```\n" + "1" * 11 + "\n```\n",
            "table " + "T" * 11 + "\n",
        ):
            with pytest.raises(TmdlError) as raised:
                parse(text)
            assert raised.value.limit
