"""A semantic model's tables, from TMDL and from model.bim (task 9.6, D-j)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from powerbi_graph import FIXTURES

from lineagepilot_core.readers.powerbi.model import (
    CALCULATED,
    DATA,
    MEASURE,
    TABLE_COLUMN,
    Model,
    ModelError,
    from_bim,
    from_tmdl,
)
from lineagepilot_core.readers.powerbi.tmdl import parse

TMDL = Path(FIXTURES) / "shop" / "Shop.SemanticModel" / "definition"
BIM = Path(FIXTURES) / "shop-bim" / "Shop.SemanticModel" / "model.bim"


def tmdl_model(files: dict[str, str]) -> Model:
    return from_tmdl("Shop", "Shop.SemanticModel", [(p, parse(t)) for p, t in files.items()])


def fixture_tmdl() -> Model:
    files = sorted(TMDL.rglob("*.tmdl"))
    return tmdl_model({f"d/{f.relative_to(TMDL).as_posix()}": f.read_text("utf-8") for f in files})


def summary(model: Model) -> dict[str, object]:
    return {
        t.name: (
            sorted((f.name, f.kind, f.source) for f in t.fields),
            [(p.name, p.kind) for p in t.partitions],
        )
        for t in model.tables
    }


class TestTmdl:
    def test_the_fixture(self):
        model = fixture_tmdl()
        assert model.file == "d/model.tmdl" and model.compatibility == 1567
        assert model.format == "tmdl"
        assert sorted(model.shared) == ["database", "server"]
        assert model.shared["database"].expression.text.startswith('"ShopPlanning" meta')
        orders = summary(model)["Orders"]
        assert ("Amount Band", CALCULATED, None) in orders[0]  # type: ignore[index]
        assert ("Order ID", DATA, "Order ID") in orders[0]  # type: ignore[index]
        assert ("Total Sales", MEASURE, None) in orders[0]  # type: ignore[index]
        assert orders[1] == [("Orders", "m")]  # type: ignore[index]

    def test_a_table_declared_in_two_files_is_one(self):
        model = tmdl_model(
            {
                "d/tables/a.tmdl": "table Orders\n\tcolumn A\n\t\tsourceColumn: a\n",
                "d/tables/b.tmdl": "table orders\n\tmeasure M = 1\n",
                "d/database.tmdl": "database\n\tcompatibilityLevel: high\n",
            }
        )
        [orders] = model.tables
        assert [f.name for f in orders.fields] == ["A", "M"] and orders.file == "d/tables/a.tmdl"
        assert model.compatibility is None and model.file == "d/tables/a.tmdl"

    def test_calculated_tables_entities_and_refresh_policies(self):
        model = tmdl_model(
            {
                "d/tables/t.tmdl": (
                    "table Dates\n\tcolumn Date\n\t\tsourceColumn: [Date]\n"
                    "\tpartition Dates = calculated\n\t\tsource = CALENDARAUTO()\n"
                    "table Sales\n\tpartition Sales = entity\n\t\tsource\n\t\t\tentityName: s\n"
                    "\t\t\texpressionSource: DatabaseQuery\n"
                    "table Big\n\tpartition Big-1 = policyRange\n\trefreshPolicy\n"
                    "\t\tsourceExpression =\n\t\t\t\tlet\n\t\t\t\t    S = 1\n\t\t\t\tin S\n"
                    "\tpartition NoType\n"
                )
            }
        )
        dates, sales, big = model.tables
        assert dates.calculated and dates.fields[0].kind == TABLE_COLUMN
        assert sales.partitions[0].entity == {
            "entityname": "s",
            "expressionsource": "DatabaseQuery",
        }
        assert big.refresh is not None and big.refresh.text == "let\n    S = 1\nin S"
        assert [p.kind for p in big.partitions] == ["policyrange", "m"]


class TestBim:
    def test_the_fixture_has_what_the_tmdl_has(self):
        model = from_bim("Shop", "Shop.SemanticModel", "b/model.bim", BIM.read_bytes())
        assert model.format == "tmsl" and model.compatibility == 1567
        assert summary(model) == summary(fixture_tmdl())
        assert sorted(model.shared) == ["database", "server"]
        orders = next(t for t in model.tables if t.name == "Orders")
        partition = orders.partitions[0]
        assert partition.expression is not None
        assert partition.expression.text.splitlines()[0] == "let"
        measure = next(f for f in orders.fields if f.name == "Sales vs Target")
        assert measure.expression is not None and "RETURN" in measure.expression.text
        # Lines are those of each object's name, after its table's
        text = BIM.read_text("utf-8").splitlines()
        assert '"Orders"' in text[orders.line - 1]
        assert '"Orders"' in text[partition.line - 1] and partition.line > orders.line
        assert '"Sales vs Target"' in text[measure.line - 1]

    def test_a_field_parameter_s_fields_column(self):
        """Its ParameterMetadata extended property, as TMSL writes it (LP-wl7)."""
        metadata = {"type": "json", "name": "ParameterMetadata", "value": {"version": 3}}
        document = {
            "model": {
                "tables": [
                    {
                        "name": "Metric",
                        "columns": [
                            {"name": "Metric", "sourceColumn": "[Value1]"},
                            {
                                "name": "Metric Fields",
                                "sourceColumn": "[Value2]",
                                "extendedProperties": [{"name": "Other"}, metadata],
                            },
                        ],
                        "partitions": [
                            {
                                "name": "Metric",
                                "source": {"type": "calculated", "expression": "{(1, 2)}"},
                            }
                        ],
                    }
                ]
            }
        }
        [table] = from_bim("M", "M.SemanticModel", "m.bim", json.dumps(document).encode()).tables
        assert [f.parameter for f in table.fields] == [False, True] and table.field_parameter

    def test_what_a_column_or_a_partition_can_be(self):
        document = {
            "compatibilityLevel": True,
            "model": {
                "tables": [
                    {
                        "name": "T",
                        "columns": [
                            {"name": "RowNumber", "type": "rowNumber"},
                            {"name": "C", "type": "calculated", "expression": ["1 +", "2"]},
                            {"name": ""},
                            "junk",
                        ],
                        "measures": [{"name": "M", "expression": 3}, {"name": None}],
                        "partitions": [
                            {"name": "Q", "source": {"type": "query", "query": "SELECT 1"}},
                            {"name": "E", "source": {"type": "entity", "entityName": "e"}},
                            {"name": "X"},
                        ],
                        "refreshPolicy": {"sourceExpression": ["let", "  a = 1", "in a"]},
                    },
                    {"name": ""},
                ],
                "expressions": [{"name": "P", "expression": 1}, {"name": 2}],
            },
        }
        model = from_bim("M", "M.SemanticModel", "m.bim", json.dumps(document).encode())
        [table] = model.tables
        assert model.compatibility is None and not model.shared
        assert [(f.name, f.kind) for f in table.fields] == [("C", CALCULATED), ("M", MEASURE)]
        assert table.fields[0].expression is not None
        assert table.fields[0].expression.text == "1 +\n2"
        assert table.fields[1].expression is None
        assert [
            (p.kind, p.expression.text if p.expression else None) for p in table.partitions
        ] == [
            ("query", "SELECT 1"),
            ("entity", None),
        ]
        assert table.partitions[1].entity == {"entityname": "e"}
        assert table.refresh is not None and table.refresh.text == "let\n  a = 1\nin a"

    @pytest.mark.parametrize(
        ("data", "message", "line"),
        [
            (b'{\n  "model": ', "the file is not JSON", 2),
            (b"[]", "it has no model", 1),
            (b'{"model": []}', "it has no model", 1),
            (b"[" * 100_000, "the file is not JSON", 1),
            (b'{"model":\n' + b"[" * 600 + b"]" * 600 + b"}", "nested more than 512 deep", 2),
        ],
        # Short IDs: pytest puts a test's ID in an environment variable, which Windows caps
        ids=["cut short", "a list", "a list of a model", "nested deeply", "past the budget"],
    )
    def test_a_file_that_is_not_a_model(self, data, message, line):
        with pytest.raises(ModelError) as raised:
            from_bim("M", "M.SemanticModel", "m.bim", data)
        assert message in raised.value.message and raised.value.file == "m.bim"
        assert raised.value.line >= 1 and (line == 1 or raised.value.line == line)
