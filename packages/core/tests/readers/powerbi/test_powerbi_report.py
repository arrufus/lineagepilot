"""A Power BI report's pages and the fields each reads (task 9.7)."""

from __future__ import annotations

import json
from typing import Any

import pytest
from powerbi_graph import CUSTOMERS, FIXTURES, ORDERS, powerbi_graph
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

from lineagepilot_core.analysis.impact import impact
from lineagepilot_core.graph.model import Confidence, EdgeKind, LineageState
from lineagepilot_core.readers.powerbi import discovery
from lineagepilot_core.readers.powerbi.link import link_powerbi
from lineagepilot_core.readers.powerbi.report import FieldRef, fields_of
from lineagepilot_core.readers.powerbi.scan import scan_powerbi

OVERVIEW = "powerbi:page.Shop/6c1a3e9b2d4f8a7c5e01"
DETAILS = "powerbi:page.Shop/9d4e2b7a1c3f5e8b6a02"


def shop_model(space: Any) -> None:
    write_model(
        space,
        {
            "Orders": table(
                "Orders",
                column("Amount", "AMOUNT"),
                column("Order Date", "ORDER_DATE", "dateTime"),
                measure("Total", "SUM(Orders[Amount])"),
                "\thierarchy Calendar\n\t\tlevel Day\n\t\t\tcolumn: 'Order Date'\n"
                "\t\tlevel Bad\n\t\t\tcolumn: Nowhere\n",
                partition("Orders", navigation("FCT_ORDERS")),
            ),
            "Files": table("Files", column("A"), partition("Files", 'Csv.Document("a")')),
        },
    )


def pages(result: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {p["name"]: p for r in result["reports"] for p in r["pages"]}


def reads(page: dict[str, Any]) -> list[tuple[str, str]]:
    return sorted((r["table"], r["field"]) for r in page.get("reads", []))


def unknowns(result: dict[str, Any]) -> list[tuple[str, str]]:
    return [(u["category"], u["file"].rsplit("/", 1)[-1]) for u in result["unknowns"]]


class TestFields:
    def test_columns_and_measures_by_table_and_by_alias(self):
        document = {
            "field": field("Orders", "Amount"),
            "filter": {
                "From": [{"Name": "o", "Entity": "Orders", "Type": 0}],
                "Where": [
                    {
                        "Condition": {
                            "Comparison": {
                                "Left": {
                                    "Measure": {
                                        "Expression": {"SourceRef": {"Source": "o"}},
                                        "Property": "Total",
                                    }
                                },
                                "Right": {"Literal": {"Value": "'secret value'"}},
                            }
                        }
                    }
                ],
            },
            "queryRef": "Stale.Name",
        }
        found = fields_of(document)
        assert found.fields == [FieldRef("Orders", "Amount"), FieldRef("Orders", "Total")]
        assert not found.problems

    def test_a_subquerys_aliases_are_its_own(self):
        document = {
            "From": [
                {"Name": "o", "Entity": "Orders"},
                {
                    "Name": "subquery",
                    "Expression": {
                        "Subquery": {
                            "Query": {
                                "From": [{"Name": "o", "Entity": "Customers"}],
                                "Select": [
                                    {
                                        "Column": {
                                            "Expression": {"SourceRef": {"Source": "o"}},
                                            "Property": "Region",
                                        }
                                    }
                                ],
                            }
                        }
                    },
                    "Type": 2,
                },
            ],
            "Where": [
                {
                    "Condition": {
                        "In": {
                            "Expressions": [
                                {
                                    "Column": {
                                        "Expression": {"SourceRef": {"Source": "o"}},
                                        "Property": "Amount",
                                    }
                                }
                            ],
                            "Table": {"SourceRef": {"Source": "subquery"}},
                        }
                    }
                },
                {
                    "Column": {
                        "Expression": {"SourceRef": {"Source": "subquery"}},
                        "Property": "Region",
                    }
                },
            ],
        }
        assert fields_of(document).fields == [
            FieldRef("Customers", "Region"),
            FieldRef("Orders", "Amount"),
        ]

    def test_hierarchies_date_variations_and_groups(self):
        variation = {
            "PropertyVariationSource": {
                "Expression": {"SourceRef": {"Entity": "Orders"}},
                "Name": "Variation",
                "Property": "Order Date",
            }
        }
        document = [
            {
                "HierarchyLevel": {
                    "Expression": {
                        "Hierarchy": {
                            "Expression": {"SourceRef": {"Entity": "Orders"}},
                            "Hierarchy": "Calendar",
                        }
                    },
                    "Level": "Day",
                }
            },
            {"Hierarchy": {"Expression": {"SourceRef": {"Entity": "Orders"}}, "Hierarchy": "H"}},
            {
                "HierarchyLevel": {
                    "Expression": {"Hierarchy": {"Expression": variation, "Hierarchy": "Date"}},
                    "Level": "Year",
                }
            },
            {"Column": {"Expression": variation, "Property": "Date"}},
            variation,
            {
                "GroupRef": {
                    "Expression": {"SourceRef": {"Entity": "Orders"}},
                    "Property": "Bands",
                    "GroupedColumns": [field("Orders", "Amount")],
                }
            },
            {"Column": {"Expression": {"TransformTableRef": {"Source": "t"}}, "Property": "x"}},
            {"HierarchyLevel": {"Expression": {"Hierarchy": "not one"}, "Level": "x"}},
            {"HierarchyLevel": {"Expression": "not one", "Level": "x"}},
        ]
        date = FieldRef("Orders", "Order Date")
        assert fields_of(document).fields == [
            FieldRef("Orders", "Day", "level", "Calendar"),
            FieldRef("Orders", "H", "hierarchy", "H"),
            date,
            date,
            date,
            FieldRef("Orders", "Bands"),
            FieldRef("Orders", "Amount"),
        ]

    def test_what_is_not_a_field_of_the_model(self):
        found = fields_of(
            [
                {"Column": {"Expression": {"SourceRef": {"Source": "x"}}, "Property": "A"}},
                {
                    "Measure": {
                        "Expression": {"SourceRef": {"Schema": "extension", "Entity": "Orders"}},
                        "Property": "Report measure",
                    }
                },
                {"Measure": {"Expression": {"SourceRef": {}}, "Property": "B"}},
                {"Literal": {"Value": "'Column'"}, "Column": "not a field"},
            ]
        )
        assert not found.fields
        assert found.problems == [
            ("x", "the alias 'x' is not one a From names"),
            (
                "Orders[Report measure]",
                "it is a measure defined in the report, which the reader does not read",
            ),
        ]

    def test_a_deep_document_does_not_recurse(self):
        document: Any = field("Orders", "Amount")
        for _ in range(50_000):
            document = {"x": [document]}
        assert fields_of(document).fields == [FieldRef("Orders", "Amount")]


class TestTheFixture:
    @pytest.mark.parametrize(("fixture", "form"), [("shop", "pbir"), ("shop-bim", "legacy")])
    def test_each_page_reads_its_visuals_and_its_filters(self, fixture, form):
        result = scan_powerbi(f"{FIXTURES}/{fixture}", f"{FIXTURES}/{fixture}")
        assert not result["unknowns"] and not result["problems"]
        [report] = result["reports"]
        assert (report["name"], report["model"], report["format"]) == ("Shop", "Shop", form)
        found = pages(result)
        overview, details = found["6c1a3e9b2d4f8a7c5e01"], found["9d4e2b7a1c3f5e8b6a02"]
        assert overview["display"] == "Overview" and details["display"] == "Details"
        # The report's filter on STATUS is on every page
        assert reads(overview) == [
            ("Customers", "Region"),
            ("Orders", "Order Date"),
            ("Orders", "STATUS"),
            ("Orders", "Sales vs Target"),
            ("Orders", "Total Sales"),
        ]
        assert reads(details) == [
            ("Customers", "Customer Name"),
            ("Orders", "Amount"),
            ("Orders", "Amount Band"),
            ("Orders", "Order ID"),
            ("Orders", "STATUS"),
        ]

    def test_the_pages_in_the_graph(self):
        graph = powerbi_graph()
        link_powerbi(graph, scan_powerbi(f"{FIXTURES}/shop", f"{FIXTURES}/shop"))
        page = graph.nodes[OVERVIEW]
        assert page.subkind == "page" and page.name == "Overview"
        assert page.properties["report"] == "Shop" and page.properties["model"] == "Shop"
        assert page.file_path == "Shop.Report/definition/pages/6c1a3e9b2d4f8a7c5e01/page.json"
        edges = {e.downstream: e for e in graph.out_edges(OVERVIEW, (EdgeKind.CONSUMES,))}
        assert edges["powerbi:table.Shop/Customers#Region"].confidence is Confidence.DECLARED
        assert "powerbi:table.Shop/Customers" in edges
        assert graph.edge(EdgeKind.PART_OF, OVERVIEW, "powerbi:model.Shop") is None  # D-f
        [evidence] = edges["powerbi:table.Shop/Customers#Region"].evidence
        assert evidence.location is not None and evidence.location.path.endswith("visual.json")
        assert graph.consumer_lineage[OVERVIEW].state is LineageState.RESOLVED
        assert set(impact(graph, [f"{CUSTOMERS}#REGION"]).nodes) >= {OVERVIEW}
        assert DETAILS not in impact(graph, [f"{CUSTOMERS}#REGION"]).nodes
        assert {OVERVIEW, DETAILS} <= set(impact(graph, [f"{ORDERS}#AMOUNT"]).nodes)


class TestPages:
    def test_names_levels_and_what_the_model_does_not_have(self, tmp_path):
        shop_model(tmp_path)
        level = {
            "HierarchyLevel": {
                "Expression": {
                    "Hierarchy": {
                        "Expression": {"SourceRef": {"Entity": "orders"}},
                        "Hierarchy": "Calendar",
                    }
                },
                "Level": "Day",
            }
        }
        write_report(
            tmp_path,
            {
                "p1": {
                    "page": {"name": "Sales", "displayName": "Sales page"},
                    "visuals": [
                        visual(
                            field("orders", "amount"),
                            field("Files", "Total", "Measure"),
                            level,
                            field("Orders", "Gone"),
                            field("Nowhere", "X"),
                            {"HierarchyLevel": {**level["HierarchyLevel"], "Level": "Bad"}},
                            {"HierarchyLevel": {**level["HierarchyLevel"], "Level": "None"}},
                        )
                    ],
                },
                "p2": {"visuals": [visual(field("Files", "A"))]},
            },
        )
        result = scan_powerbi(tmp_path, tmp_path)
        found = pages(result)
        sales = found["Sales"]
        assert sales["display"] == "Sales page"
        # Names as the model has them; a measure named with another table is still the measure
        assert reads(sales) == [("Orders", "Amount"), ("Orders", "Order Date"), ("Orders", "Total")]
        assert [u["reference"] for u in sales["unknowns"]] == [
            "Orders[Gone]",
            "Nowhere[X]",
            "orders[Bad]",
            "orders[None]",
        ]
        # A page with no page.json is named by its folder
        assert reads(found["p2"]) == [("Files", "A")]
        graph = powerbi_graph()
        summary = link_powerbi(graph, result)
        node = "powerbi:page.Shop/Sales"
        assert graph.nodes[node].name == "Sales page"
        assert graph.consumer_lineage[node].state is LineageState.PARTIAL
        assert len([u for u in graph.unresolved if u.subject == node]) == 4
        # p2 reads only a table of files, which is not a node; the table of files is unlinked too
        assert "powerbi:page.Shop/p2" not in graph.nodes and summary.unlinked == 2

    def test_versions(self, tmp_path):
        shop_model(tmp_path)
        write_report(
            tmp_path,
            {
                "p": {
                    "page": {
                        "$schema": f"{SCHEMAS}/definition/page/2.9.0/schema.json",
                        "name": "p",
                    },
                    "visuals": [
                        visual(field("Orders", "Amount"), version="3.0.0"),
                        visual(field("Orders", "Total", "Measure"), version="2.14.0"),
                        visual(field("Orders", "Order Date"), version="1.4.0"),
                    ],
                }
            },
        )
        result = scan_powerbi(tmp_path, tmp_path)
        assert reads(pages(result)["p"]) == [("Orders", "Order Date"), ("Orders", "Total")]
        [unknown] = result["unknowns"]
        assert unknown["category"] == "format_version" and unknown["file"].endswith(
            "v0/visual.json"
        )
        assert "visualContainer 3.0.0, a major version newer" in unknown["reason"]
        assert result["problems"] == [
            "1 report file in page 2.9.0, newer than the page 2.1.0 the reader was built for, read "
            "as that",
            "1 report file in visualContainer 2.14.0, newer than the visualContainer 2.13.0 the "
            "reader was built for, read as that",
        ]

    def test_files_that_cannot_be_read(self, tmp_path, monkeypatch):
        shop_model(tmp_path)
        write_report(
            tmp_path,
            {
                "p": {
                    "page": {"name": "p"},
                    "visuals": ["{not json", visual(field("Orders", "Amount"))],
                }
            },
            report=[],  # type: ignore[arg-type]
        )
        monkeypatch.setattr(discovery, "PBIR_SIZE_CAP", 1000)
        (tmp_path / "pbi" / "Shop.Report" / "definition" / "pages" / "p" / "page.json").write_text(
            json.dumps({"name": "p", "x": "y" * 1500}), encoding="utf-8"
        )
        result = scan_powerbi(tmp_path, tmp_path)
        assert reads(pages(result)["p"]) == [("Orders", "Amount")]
        assert sorted(unknowns(result)) == [("limit", "page.json"), ("syntax_error", "visual.json")]


class TestWhichModel:
    @pytest.mark.parametrize(
        ("pointer", "category", "reason"),
        [
            (
                {"datasetReference": {"byConnection": {"connectionString": "Data Source=..."}}},
                "service_object",
                "a semantic model in the Power BI service",
            ),
            (
                {"datasetReference": {"byPath": {"path": "../Elsewhere.SemanticModel"}}},
                "not_literal",
                "names the semantic model '../Elsewhere.SemanticModel', which the reader did not",
            ),
            ({"datasetReference": {}}, "not_literal", "names no semantic model by its path"),
            ([], "syntax_error", "definition.pbir is not a JSON object"),
            (
                {"$schema": f"{SCHEMAS}/definitionProperties/3.0.0/schema.json"},
                "format_version",
                "definitionProperties 3.0.0, a major version newer",
            ),
        ],
        ids=["by connection", "missing", "no path", "not an object", "newer"],
    )
    def test_a_report_whose_model_is_not_read(self, tmp_path, pointer, category, reason):
        shop_model(tmp_path)
        write_report(
            tmp_path, {"p": {"visuals": [visual(field("Orders", "Amount"))]}}, pointer=pointer
        )
        result = scan_powerbi(tmp_path, tmp_path)
        assert not result["reports"]
        [unknown] = result["unknowns"]
        assert unknown["category"] == category and reason in unknown["reason"]
        assert unknown["file"].endswith("definition.pbir") and unknown["whole_file"]
        graph = powerbi_graph()
        link_powerbi(graph, result)
        [found] = [u for u in graph.unresolved if u.subject.startswith("powerbi:pbi/Shop.Report")]
        assert graph.unknown_scope[found] is None  # in every review

    def test_a_report_with_no_definition_pbir_and_one_that_is_not_json(self, tmp_path):
        shop_model(tmp_path)
        root = write_report(tmp_path, {"p": {"visuals": [visual(field("Orders", "Amount"))]}})
        (root / "definition.pbir").unlink()
        result = scan_powerbi(tmp_path, tmp_path)
        assert unknowns(result) == [("not_literal", "report.json")]
        (root / "definition.pbir").write_text("{", encoding="utf-8")
        assert unknowns(scan_powerbi(tmp_path, tmp_path)) == [("syntax_error", "definition.pbir")]

    def test_a_pbix_is_binary(self, tmp_path):
        (tmp_path / "Old.pbix").write_bytes(b"PK\x03\x04 a zip")
        result = scan_powerbi(tmp_path, tmp_path)
        [unknown] = result["unknowns"]
        assert unknown["category"] == "binary_file" and unknown["file"] == "Old.pbix"
        graph = powerbi_graph()
        summary = link_powerbi(graph, result)
        [found] = graph.unresolved
        assert found.reference == "binary file" and "Save it as a Power BI Project" in found.reason
        assert summary.analysed and summary.files == 1 and summary.reason is None


class TestLegacy:
    def report(self, space: Any, sections: list[dict[str, Any]], filters: Any = "[]") -> None:
        root = space / "pbi" / "Shop.Report"
        root.mkdir(parents=True)
        (root / "definition.pbir").write_text(
            json.dumps({"datasetReference": {"byPath": {"path": "../Shop.SemanticModel"}}}),
            encoding="utf-8",
        )
        document = {"config": '{"version": "5.59"}', "filters": filters, "sections": sections}
        (root / "report.json").write_text(json.dumps(document, indent=2), encoding="utf-8")

    def test_sections_and_their_strings(self, tmp_path):
        shop_model(tmp_path)
        query = {
            "singleVisual": {
                "prototypeQuery": {
                    "From": [{"Name": "o", "Entity": "Orders", "Type": 0}],
                    "Select": [
                        {
                            "Column": {
                                "Expression": {"SourceRef": {"Source": "o"}},
                                "Property": "Amount",
                            },
                            "Name": "Stale.Name",
                        }
                    ],
                }
            }
        }
        self.report(
            tmp_path,
            [
                {
                    "name": "s1",
                    "displayName": "One",
                    "filters": json.dumps([{"expression": field("Orders", "Order Date")}]),
                    "visualContainers": [
                        {"config": json.dumps(query)},
                        {"config": "{not json", "filters": ""},
                        "junk",
                    ],
                },
                {"displayName": "no name"},
            ],
            filters=json.dumps([{"expression": field("Orders", "Total", "Measure")}]),
        )
        result = scan_powerbi(tmp_path, tmp_path)
        [page] = result["reports"][0]["pages"]
        assert page["display"] == "One" and page["line"] > 1
        assert reads(page) == [("Orders", "Amount"), ("Orders", "Order Date"), ("Orders", "Total")]
        [unknown] = page["unknowns"]
        assert (
            unknown["category"] == "syntax_error"
            and "a visual's config is not JSON" in unknown["reason"]
        )

    def test_a_report_json_that_is_not_a_report(self, tmp_path):
        shop_model(tmp_path)
        self.report(tmp_path, [])
        (tmp_path / "pbi" / "Shop.Report" / "report.json").write_text("[]", encoding="utf-8")
        result = scan_powerbi(tmp_path, tmp_path)
        assert unknowns(result) == [("syntax_error", "report.json")]
        assert result["reports"][0]["pages"] == []

    def test_pbir_replaces_report_json(self, tmp_path):
        shop_model(tmp_path)
        root = write_report(tmp_path, {"p": {"visuals": [visual(field("Orders", "Amount"))]}})
        (root / "report.json").write_text("{}", encoding="utf-8")
        result = scan_powerbi(tmp_path, tmp_path)
        assert result["reports"][0]["format"] == "pbir"
        assert result["problems"] == [
            "pbi/Shop.Report/report.json was not read: its folder has a definition folder, which "
            "replaces it"
        ]


def test_a_declared_page(tmp_path):
    (tmp_path / ".lineagepilot").mkdir()
    (tmp_path / ".lineagepilot" / "lineage.yml").write_text(
        "consumers:\n  - id: powerbi:page.Finance/Board\n    name: Board\n    tool: powerbi\n"
        "    consumes: [model.shop.fct_orders]\n",
        encoding="utf-8",
    )
    graph = powerbi_graph()
    link_powerbi(graph, scan_powerbi(tmp_path, tmp_path))
    assert graph.nodes["powerbi:page.Finance/Board"].subkind == "page"
