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
        # A measure the report defines is named with its extension's schema, for the report to
        # find among its own (LP-hd1)
        assert found.fields == [FieldRef("Orders", "Report measure", schema="extension")]
        assert found.problems == [("x", "the alias 'x' is not one a From names")]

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


def extension_field(table: str, name: str) -> dict[str, Any]:
    """A measure the report defines, as PBIR names one: with the extension's schema."""
    return {
        "Measure": {
            "Expression": {"SourceRef": {"Schema": "extension", "Entity": table}},
            "Property": name,
        }
    }


def write_extensions(
    root: Any, entities: dict[str, list[dict[str, Any]]], version: str = "1.0.0"
) -> str:
    """A report's reportExtensions.json, with a measure's entity and name on lines of their own;
    the file's path, from the workspace."""
    document = {
        "$schema": f"{SCHEMAS}/definition/reportExtension/{version}/schema.json",
        "name": "extension",
        "entities": [{"name": n, "measures": m} for n, m in entities.items()],
    }
    path = root / "definition" / "reportExtensions.json"
    path.write_text(json.dumps(document, indent=2), encoding="utf-8")
    return f"pbi/{root.name}/definition/reportExtensions.json"


def report_measure(name: str, dax: str | None, **more: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"name": name, "dataType": "Text", **more}
    if dax is not None:
        out["expression"] = dax
    return out


def line_of(path: Any, text: str) -> int:
    return next(i for i, line in enumerate(path.read_text().splitlines(), 1) if text in line)


class TestReportMeasures:
    """The measures a PBIR report defines in reportExtensions.json (LP-hd1)."""

    def test_a_report_measure_is_a_measure_of_its_table(self, tmp_path):
        shop_model(tmp_path)
        root = write_report(
            tmp_path,
            {
                "p": {
                    "page": {"name": "p"},
                    # Named without the schema, as some files do, and with it
                    "visuals": [
                        visual(field("Orders", "Label", "Measure")),
                        visual(extension_field("orders", "share")),
                    ],
                }
            },
        )
        file = write_extensions(
            root,
            {
                "orders": [
                    report_measure("Label", '"Total: " & FORMAT([Total], "0")'),
                    # Another of the report's measures, and a column
                    report_measure("Share", "DIVIDE([Label], SUM(Orders[Amount]))"),
                ]
            },
        )
        result = scan_powerbi(tmp_path, tmp_path)
        page = pages(result)["p"]
        assert reads(page) == [("Orders", "Label"), ("Orders", "Share")]
        assert "unknowns" not in page
        [orders] = [t for t in result["models"][0]["tables"] if t["name"] == "Orders"]
        added = {c["name"]: c for c in orders["columns"] if c.get("file") == file}
        path = tmp_path / file
        assert added == {
            "Label": {
                "name": "Label",
                "kind": "measure",
                "type": "Text",
                "file": file,
                "line": line_of(path, '"Label"'),
                "refs": [["Orders", "Total"]],
            },
            "Share": {
                "name": "Share",
                "kind": "measure",
                "type": "Text",
                "file": file,
                "line": line_of(path, '"Share"'),
                "refs": [["Orders", "Amount"], ["Orders", "Label"]],
            },
        }
        assert result["hashes"][file]
        # In the graph: a measure of its table, which reads through the model's measure to the
        # dbt column, and which the page reads
        graph = powerbi_graph()
        link_powerbi(graph, result)
        table = "powerbi:table.Shop/Orders"
        assert graph.columns[f"{table}#Label"].semantic_type == "measure"
        assert graph.edge(EdgeKind.CONSUMES, f"{table}#Label", f"{table}#Total") is not None
        assert graph.edge(EdgeKind.CONSUMES, f"{table}#Share", f"{table}#Label") is not None
        page_node = "powerbi:page.Shop/p"
        assert graph.edge(EdgeKind.CONSUMES, page_node, f"{table}#Share") is not None
        assert graph.consumer_lineage[page_node].state is LineageState.RESOLVED
        [evidence] = graph.edge(EdgeKind.CONSUMES, f"{table}#Label", f"{table}#Total").evidence
        assert evidence.location.start_line == line_of(path, '"Label"') - 1  # counted from 0
        # A change to the dbt column reaches the page through the report's measures
        assert page_node in impact(graph, [f"{ORDERS}#AMOUNT"]).nodes

    def test_what_a_report_measure_cannot_be(self, tmp_path):
        shop_model(tmp_path)
        root = write_report(
            tmp_path,
            {
                "p": {
                    "page": {"name": "p"},
                    "visuals": [
                        visual(
                            field("Orders", "Amount"),
                            extension_field("Orders", "Missing"),
                            # An alias no From names, still at the page
                            {
                                "Column": {
                                    "Expression": {"SourceRef": {"Source": "x"}},
                                    "Property": "A",
                                }
                            },
                        )
                    ],
                }
            },
        )
        file = write_extensions(
            root,
            {
                "Nowhere": [report_measure("Lost", "1")],
                "Measures not a list": "x",  # type: ignore[dict-item]
                "Orders": [
                    report_measure("Total", "2"),  # the model's measure's name
                    report_measure("Twice", "3"),
                    report_measure("twice", "4"),
                    report_measure("No DAX", None),
                    "not a measure",  # type: ignore[list-item]
                ],
            },
        )
        path = tmp_path / file
        document = json.loads(path.read_text())
        document["entities"].append("not an entity")  # after the rest, whose lines stay
        path.write_text(json.dumps(document, indent=2), encoding="utf-8")
        result = scan_powerbi(tmp_path, tmp_path)
        found = [
            (u["category"], u["line"], u["reason"]) for u in result["unknowns"] if u["file"] == file
        ]
        assert found == [
            (
                "not_literal",
                line_of(path, '"Lost"'),
                "the report's measure 'Lost' is on the table 'Nowhere', which its model does not "
                "have",
            ),
            (
                "not_literal",
                line_of(path, '"Total"'),
                "the report's measure 'Total' has the name of a field of its model, or of another "
                "of its measures",
            ),
            (
                "not_literal",
                line_of(path, '"twice"'),
                "the report's measure 'twice' has the name of a field of its model, or of another "
                "of its measures",
            ),
            (
                "not_literal",
                line_of(path, '"No DAX"'),
                "the report's measure 'No DAX' has no DAX expression",
            ),
        ]
        [orders] = [t for t in result["models"][0]["tables"] if t["name"] == "Orders"]
        assert [c["name"] for c in orders["columns"] if c.get("file") == file] == ["Twice"]
        assert [(u["reference"], u["reason"]) for u in pages(result)["p"]["unknowns"]] == [
            (
                "Orders[Missing]",
                "it is a measure defined in the report, which reportExtensions.json does not "
                "define",
            ),
            ("x", "the alias 'x' is not one a From names"),
        ]

    def test_without_the_file_a_report_measure_is_not_read(self, tmp_path):
        shop_model(tmp_path)
        page = {"page": {"name": "p"}, "visuals": [visual(extension_field("Orders", "Label"))]}
        write_report(tmp_path, {"p": page})
        [unknown] = pages(scan_powerbi(tmp_path, tmp_path))["p"]["unknowns"]
        assert unknown["reason"] == (
            "it is a measure defined in the report, which the reader does not read"
        )
        # Nor is one of a major version newer than the pin, nor a file that is not an object
        for version, document in (("2.0.0", None), ("1.0.0", [])):
            space = tmp_path / version / str(document)
            space.mkdir(parents=True)
            shop_model(space)
            root = write_report(space, {"p": page})
            file = write_extensions(root, {"Orders": [report_measure("Label", "1")]}, version)
            if document is not None:
                (space / file).write_text(json.dumps(document), encoding="utf-8")
            result = scan_powerbi(space, space)
            [unknown] = pages(result)["p"]["unknowns"]
            assert unknown["reason"].endswith("which the reader does not read")
            [whole] = [u for u in result["unknowns"] if u["file"] == file]
            assert whole["category"] == ("format_version" if document is None else "syntax_error")

    def test_two_reports_that_define_one_measure_read_what_either_does(self, tmp_path):
        shop_model(tmp_path)
        files = []
        for name, dax in (("A", "[Total]"), ("B", "SUM(Orders[Amount])")):
            page = {"page": {"name": "p"}, "visuals": [visual(field("Orders", "Label", "Measure"))]}
            root = write_report(tmp_path, {"p": page}, name=name)
            files.append(write_extensions(root, {"Orders": [report_measure("Label", dax)]}))
        result = scan_powerbi(tmp_path, tmp_path)
        [orders] = [t for t in result["models"][0]["tables"] if t["name"] == "Orders"]
        [label] = [c for c in orders["columns"] if c["name"] == "Label"]
        assert label["file"] == files[0]
        assert label["refs"] == [["Orders", "Total"], ["Orders", "Amount"]]
        graph = powerbi_graph()
        link_powerbi(graph, result)
        for report in ("A", "B"):
            node = f"powerbi:page.{report}/p"
            assert graph.edge(EdgeKind.CONSUMES, node, "powerbi:table.Shop/Orders#Label")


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

    def test_a_visual_nested_past_the_budget_is_not_read(self, tmp_path):
        # A string of JSON has no file's cap, so the budgets of ``safe_json`` hold for it (LP-0v2)
        shop_model(tmp_path)
        deep = "[" * 600 + "]" * 600
        self.report(tmp_path, [{"name": "s1", "visualContainers": [{"config": deep}]}])
        [page] = scan_powerbi(tmp_path, tmp_path)["reports"][0]["pages"]
        [unknown] = page["unknowns"]
        assert unknown["category"] == "syntax_error" and unknown["reason"] == (
            "a visual's config is not JSON: the JSON is nested more than 512 deep"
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
