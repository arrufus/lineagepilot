"""What a read of the Power BI models adds to a graph (task 9.6)."""

from __future__ import annotations

from typing import Any

import pytest
from powerbi_graph import CUSTOMERS, FIXTURES, ORDERS, STG, powerbi_graph
from powerbi_workspace import (
    calculated,
    column,
    measure,
    native,
    navigation,
    partition,
    table,
    write_model,
)

from lineagepilot_core.analysis.impact import impact
from lineagepilot_core.graph.model import (
    Confidence,
    EdgeKind,
    LineageState,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    ReaderSummary,
)
from lineagepilot_core.readers.airflow.link import link_airflow
from lineagepilot_core.readers.airflow.scan import scan_airflow
from lineagepilot_core.readers.powerbi.link import (
    link_powerbi,
    mark_not_analysed,
    unlink_powerbi,
)
from lineagepilot_core.readers.powerbi.reader import PowerBIReader
from lineagepilot_core.readers.powerbi.scan import scan_powerbi

MODEL = "powerbi:model.Shop"
PAGES = ("powerbi:page.Shop/6c1a3e9b2d4f8a7c5e01", "powerbi:page.Shop/9d4e2b7a1c3f5e8b6a02")
# A table named by its schema and name only, which one relation ends with
PARTIAL = 'let S = Sql.Databases("s"), T = S{[Schema="MARTS",Item="FCT_ORDERS"]}[Data] in T'
TABLE = "powerbi:table.Shop/Orders"


def linked(space: Any, graph: MetadataGraph | None = None) -> tuple[MetadataGraph, ReaderSummary]:
    graph = graph if graph is not None else powerbi_graph()
    return graph, link_powerbi(graph, scan_powerbi(space, space))


def consumes(graph: MetadataGraph, source: str) -> dict[str, Confidence]:
    return {e.downstream: e.confidence for e in graph.out_edges(source, (EdgeKind.CONSUMES,))}


def ours(graph: MetadataGraph) -> list[str]:
    return sorted(n.id for n in graph.nodes.values() if n.tool == "powerbi")


class TestTheFixture:
    @pytest.mark.parametrize("fixture", ["shop", "shop-bim"])
    def test_tables_columns_and_measures(self, fixture):
        graph, summary = linked(f"{FIXTURES}/{fixture}")
        assert ours(graph) == [MODEL, *PAGES, "powerbi:table.Shop/Customers", TABLE]
        model = graph.nodes[MODEL]
        assert model.kind is NodeKind.CONSUMER and model.subkind == "semantic_model"
        assert model.properties["compatibilityLevel"] == 1567
        table_node = graph.nodes[TABLE]
        assert table_node.subkind == "table" and table_node.properties["model"] == "Shop"
        assert graph.edge(EdgeKind.PART_OF, TABLE, MODEL) is not None
        assert consumes(graph, TABLE) == {ORDERS: Confidence.INFERRED}
        assert consumes(graph, f"{TABLE}#Order ID") == {f"{ORDERS}#ORDER_ID": Confidence.INFERRED}
        assert consumes(graph, f"{TABLE}#Total Sales") == {f"{TABLE}#Amount": Confidence.INFERRED}
        # 'Sales Targets' reads nothing of dbt, so it is not a node and nothing reads it
        assert consumes(graph, f"{TABLE}#Sales vs Target") == {
            f"{TABLE}#Total Sales": Confidence.INFERRED
        }
        assert graph.columns[f"{TABLE}#Total Sales"].semantic_type == "measure"
        assert consumes(graph, "powerbi:table.Shop/Customers#Customer Name") == {
            f"{CUSTOMERS}#CUSTOMER_NAME": Confidence.INFERRED
        }
        assert graph.consumer_lineage[TABLE].state is LineageState.RESOLVED
        # The tables and the report's two pages (task 9.7). The links are the two tables' reads
        # of dbt's models; what the pages read is Power BI's own (LP-q4c8)
        assert summary.consumers == 5 and summary.links == 2 and summary.unlinked == 1
        assert summary.unknowns == 0 and summary.analysed and summary.files >= 1

    def test_a_renamed_column_reaches_the_columns_and_measures_on_it(self):
        graph, _ = linked(f"{FIXTURES}/shop")
        found = impact(graph, [f"{STG}#AMOUNT"])
        assert found.nodes[TABLE].columns == [
            f"{TABLE}#Amount",
            f"{TABLE}#Amount Band",
            f"{TABLE}#Sales vs Target",
            f"{TABLE}#Total Sales",
        ]
        assert MODEL in found.nodes
        found = impact(graph, [f"{ORDERS}#STATUS"])
        assert found.nodes[TABLE].columns == [f"{TABLE}#STATUS"]

    def test_evidence_is_at_the_line_in_the_file(self):
        graph, _ = linked(f"{FIXTURES}/shop")
        edge = graph.edge(EdgeKind.CONSUMES, TABLE, ORDERS)
        assert edge is not None
        [evidence] = edge.evidence
        assert evidence.origin is Origin.POWERBI_PROJECT
        location = evidence.location
        assert location is not None
        assert location.path == "Shop.SemanticModel/definition/tables/Orders.tmdl"
        assert location.start_line == 79  # the navigation step's line, from 0
        assert evidence.artifact is not None and evidence.artifact.sha256


class TestTables:
    def test_a_partial_name_and_a_parameter_are_heuristic(self, tmp_path):
        write_model(
            tmp_path,
            {
                "P": table(
                    "P",
                    column("A", "AMOUNT"),
                    partition(
                        "P",
                        PARTIAL,
                    ),
                )
            },
        )
        graph, _ = linked(tmp_path)
        node = "powerbi:table.Shop/P"
        assert consumes(graph, node) == {ORDERS: Confidence.HEURISTIC}
        assert consumes(graph, f"{node}#A") == {f"{ORDERS}#AMOUNT": Confidence.HEURISTIC}

    def test_a_partial_name_several_relations_end_with(self, tmp_path):
        graph = powerbi_graph()
        other = "model.other.fct_orders"
        graph.add_node(Node(other, NodeKind.MODEL, "fct_orders", package="other"))
        graph.add_node(Node("relation:OTHER.MARTS.FCT_ORDERS", NodeKind.RELATION, "x"))
        graph.add_edge(
            EdgeKind.MATERIALISES,
            other,
            "relation:OTHER.MARTS.FCT_ORDERS",
            graph.out_edges(ORDERS, (EdgeKind.MATERIALISES,))[0].evidence[0],
        )
        write_model(
            tmp_path,
            {
                "P": table(
                    "P",
                    column("A"),
                    partition(
                        "P",
                        PARTIAL,
                    ),
                )
            },
        )
        graph, _ = linked(tmp_path, graph)
        [unknown] = [u for u in graph.unresolved if u.subject == "powerbi:table.Shop/P"]
        assert "the end of 2 relations' names" in unknown.reason
        assert graph.unknown_scope[unknown] == frozenset(
            {ORDERS, other, "relation:SHOP_DB.MARTS.FCT_ORDERS", "relation:OTHER.MARTS.FCT_ORDERS"}
        )
        assert not consumes(graph, "powerbi:table.Shop/P")

    def test_a_table_whose_source_cannot_be_known_is_in_every_review(self, tmp_path):
        write_model(
            tmp_path,
            {"R": table("R", column("A"), partition("R", 'AmazonRedshift.Database("h", "d")'))},
        )
        graph, summary = linked(tmp_path)
        node = "powerbi:table.Shop/R"
        assert node in graph.nodes and graph.consumer_lineage[node].state is LineageState.UNKNOWN
        [unknown] = graph.unresolved
        assert unknown.subject == node and unknown.reference == "value not known"
        assert "AmazonRedshift.Database" in unknown.reason and graph.unknown_scope[unknown] is None
        assert summary.unknowns == 1

    def test_a_table_of_files_is_not_a_node_unless_it_reads_one(self, tmp_path):
        write_model(
            tmp_path,
            {
                "Orders": table(
                    "Orders", column("AMOUNT"), partition("Orders", navigation("FCT_ORDERS"))
                ),
                "Files": table("Files", column("A"), partition("Files", 'Csv.Document("a")')),
                "_Measures": table(
                    "_Measures",
                    measure("Total", "SUM(Orders[AMOUNT])"),
                    measure("Of files", "COUNTROWS(Files) + SUM(Files[A])"),
                    partition("_Measures", "#table({}, {})"),
                ),
            },
        )
        graph, summary = linked(tmp_path)
        assert ours(graph) == [MODEL, TABLE, "powerbi:table.Shop/_Measures"]
        assert summary.unlinked == 1
        assert consumes(graph, "powerbi:table.Shop/_Measures") == {TABLE: Confidence.INFERRED}
        assert consumes(graph, "powerbi:table.Shop/_Measures#Total") == {
            f"{TABLE}#AMOUNT": Confidence.INFERRED
        }
        assert not consumes(graph, "powerbi:table.Shop/_Measures#Of files")
        found = impact(graph, [f"{ORDERS}#AMOUNT"])
        assert found.nodes["powerbi:table.Shop/_Measures"].columns == [
            "powerbi:table.Shop/_Measures#Total"
        ]

    def test_a_measure_that_counts_a_table_s_rows_reads_the_table(self, tmp_path):
        """COUNTROWS('Orders') names the table alone: the measure reads it at node level, so a
        change to any of its columns reaches the measure, as the labels have it (LP-ngf)."""
        write_model(
            tmp_path,
            {
                "Orders": table(
                    "Orders",
                    column("AMOUNT"),
                    measure("Own count", "COUNTROWS(Orders)"),
                    partition("Orders", navigation("FCT_ORDERS")),
                ),
                "_Measures": table(
                    "_Measures",
                    measure("Orders", "COUNTROWS('Orders')"),
                    measure("Sum", "SUMX(Orders, Orders[AMOUNT])"),
                    partition("_Measures", "#table({}, {})"),
                ),
            },
        )
        graph, _ = linked(tmp_path)
        measures = "powerbi:table.Shop/_Measures"
        assert measures in graph.nodes  # it reads a table that reads dbt
        assert consumes(graph, measures) == {TABLE: Confidence.INFERRED}
        assert consumes(graph, f"{measures}#Orders") == {TABLE: Confidence.INFERRED}
        assert consumes(graph, f"{measures}#Sum") == {f"{TABLE}#AMOUNT": Confidence.INFERRED}
        assert consumes(graph, f"{TABLE}#Own count") == {TABLE: Confidence.INFERRED}
        found = impact(graph, [f"{ORDERS}#AMOUNT"])
        assert found.nodes[measures].columns == [f"{measures}#Orders", f"{measures}#Sum"]
        assert f"{TABLE}#Own count" in found.nodes[TABLE].columns

    def test_a_model_that_reads_nothing_of_the_project(self, tmp_path):
        write_model(tmp_path, {"F": table("F", column("A"), partition("F", 'Excel.Workbook("a")'))})
        graph, summary = linked(tmp_path)
        assert not ours(graph) and summary.unlinked == 2


PARAMETER_METADATA = (
    "\t\textendedProperty ParameterMetadata =\n"
    '\t\t\t\t{\n\t\t\t\t  "version": 3,\n\t\t\t\t  "kind": 2\n\t\t\t\t}\n'
)


def field_parameter(name: str, rows: str, marked: bool = True) -> str:
    """A field parameter as Desktop writes one: a calculated table of rows of a name, a NAMEOF()
    and an order, whose fields column has the ParameterMetadata extended property."""
    return table(
        name,
        column(name, "[Value1]"),
        column(f"{name} Fields", "[Value2]") + (PARAMETER_METADATA if marked else ""),
        column(f"{name} Order", "[Value3]", "int64"),
        partition(name, rows, "calculated"),
    )


class TestFieldParameters:
    """A field parameter reads what its fields read, through its fields column only (LP-wl7)."""

    ROWS = (
        "{\n"
        "    (\"Total\", NAMEOF('_Measures'[Total]), 0),\n"
        '    ("Amount", NAMEOF(Orders[AMOUNT]), 1)\n'
        "}"
    )

    def write(self, space: Any, marked: bool = True) -> None:
        write_model(
            space,
            {
                "Orders": table(
                    "Orders", column("AMOUNT"), partition("Orders", navigation("FCT_ORDERS"))
                ),
                "_Measures": table(
                    "_Measures",
                    measure("Total", "[Subtotal] * 2"),
                    measure("Subtotal", "SUM(Orders[AMOUNT])"),
                    # The selected field's name, as a visual's title: a literal of the parameter
                    measure("Title", 'SELECTEDVALUE(Metric[Metric]) & " by month"'),
                    partition("_Measures", "#table({}, {})"),
                ),
                "Metric": field_parameter("Metric", self.ROWS, marked),
            },
        )

    def test_its_fields_column_reads_the_fields_and_its_other_columns_nothing(self, tmp_path):
        self.write(tmp_path)
        result = scan_powerbi(tmp_path, tmp_path)
        [metric] = [t for t in result["models"][0]["tables"] if t["name"] == "Metric"]
        columns = {c["name"]: c for c in metric["columns"]}
        assert {k: (c.get("refs"), c.get("tables")) for k, c in columns.items()} == {
            "Metric": (None, None),
            # The tables its DAX names, as a calculated table's columns read them
            "Metric Fields": (
                [["_Measures", "Total"], ["Orders", "AMOUNT"]],
                ["Orders", "_Measures"],
            ),
            "Metric Order": (None, None),
        }
        assert metric["tables"] == ["Orders", "_Measures"]
        graph = powerbi_graph()
        link_powerbi(graph, result)
        node, measures = "powerbi:table.Shop/Metric", "powerbi:table.Shop/_Measures"
        assert set(consumes(graph, node)) == {TABLE, measures}
        assert set(consumes(graph, f"{node}#Metric Fields")) == {
            f"{measures}#Total",
            f"{TABLE}#AMOUNT",
            TABLE,
            measures,
        }
        assert not consumes(graph, f"{node}#Metric")
        # A title on the selected field's name reads no dbt column
        assert consumes(graph, f"{measures}#Title") == {f"{node}#Metric": Confidence.INFERRED}
        found = impact(graph, [f"{ORDERS}#AMOUNT"])
        assert found.nodes[node].columns == [f"{node}#Metric Fields"]
        assert f"{measures}#Title" not in found.nodes[measures].columns

    def test_a_calculated_table_that_is_no_field_parameter_reads_its_dax_in_every_column(
        self, tmp_path
    ):
        self.write(tmp_path, marked=False)
        result = scan_powerbi(tmp_path, tmp_path)
        [metric] = [t for t in result["models"][0]["tables"] if t["name"] == "Metric"]
        read = ([["_Measures", "Total"], ["Orders", "AMOUNT"]], ["Orders", "_Measures"])
        assert [(c.get("refs"), c.get("tables")) for c in metric["columns"]] == [read] * 3
        assert metric["tables"] == ["Orders", "_Measures"]

    def test_measures_that_name_each_other_are_read_once(self, tmp_path):
        write_model(
            tmp_path,
            {
                "Orders": table(
                    "Orders", column("AMOUNT"), partition("Orders", navigation("FCT_ORDERS"))
                ),
                "_Measures": table(
                    "_Measures",
                    measure("A", "[B] + COUNTROWS(Orders)"),
                    measure("B", "[A] + [Broken] + [Empty]"),
                    measure("Broken", 'SUM(Orders[AMOUNT]) & "'),
                    "\tmeasure Empty\n",  # no DAX
                    partition("_Measures", "#table({}, {})"),
                ),
                "Metric": field_parameter("Metric", '{("A", NAMEOF([A]), 0)}'),
            },
        )
        result = scan_powerbi(tmp_path, tmp_path)
        [metric] = [t for t in result["models"][0]["tables"] if t["name"] == "Metric"]
        fields = next(c for c in metric["columns"] if c["name"] == "Metric Fields")
        # A counts Orders' rows; Broken's DAX cannot be read, which its own unknown says, and
        # Empty has none
        assert (fields["refs"], fields["tables"]) == ([["_Measures", "A"]], ["Orders"])


class TestColumns:
    def test_a_column_the_catalog_does_not_list(self, tmp_path):
        write_model(
            tmp_path,
            {
                "Orders": table(
                    "Orders", column("Gone"), partition("Orders", navigation("FCT_ORDERS"))
                )
            },
        )
        graph, _ = linked(tmp_path)
        [unknown] = graph.unresolved
        assert unknown.subject == f"{TABLE}#Gone" and unknown.reference == "fct_orders.Gone"
        assert "has no column 'Gone'" in unknown.reason
        assert graph.consumer_lineage[TABLE].state is LineageState.PARTIAL
        assert unknown not in graph.unknown_scope

    def test_a_column_that_reads_its_tables_whole(self, tmp_path):
        m = navigation("FCT_ORDERS").replace(
            "in\n    T", ',\n    A = Table.AddColumn(T, "Year", each fxYear(_))\nin\n    A'
        )
        write_model(
            tmp_path,
            {"Orders": table("Orders", column("Year"), column("STATUS"), partition("Orders", m))},
        )
        graph, _ = linked(tmp_path)
        assert consumes(graph, f"{TABLE}#Year") == {ORDERS: Confidence.INFERRED}
        assert graph.consumer_lineage[TABLE].state is LineageState.RESOLVED
        found = impact(graph, [f"{ORDERS}#ORDER_ID"])
        assert found.nodes[TABLE].columns == [f"{TABLE}#Year"]

    def test_a_column_added_from_the_rows_fields(self, tmp_path):
        """It reads the columns its each names, and a change to another column does not reach
        it (LP-8xgs)."""
        added = 'Table.AddColumn(T, "Net", each [AMOUNT] - (if [STATUS] = "void" then 0 else 1))'
        m = navigation("FCT_ORDERS").replace("in\n    T", f",\n    A = {added}\nin\n    A")
        write_model(
            tmp_path,
            {"Orders": table("Orders", column("Net"), column("STATUS"), partition("Orders", m))},
        )
        graph, _ = linked(tmp_path)
        assert graph.consumer_lineage[TABLE].state is LineageState.RESOLVED
        found = impact(graph, [f"{ORDERS}#AMOUNT"])
        assert found.nodes[TABLE].columns == [f"{TABLE}#Net"]
        found = impact(graph, [f"{ORDERS}#STATUS"])
        assert found.nodes[TABLE].columns == [f"{TABLE}#Net", f"{TABLE}#STATUS"]
        assert TABLE not in impact(graph, [f"{ORDERS}#ORDER_ID"]).nodes

    def test_dax_that_names_what_the_model_does_not_have(self, tmp_path):
        write_model(
            tmp_path,
            {
                "Orders": table(
                    "Orders",
                    column("AMOUNT"),
                    calculated("Odd", "Orders[Nope]"),
                    partition("Orders", navigation("FCT_ORDERS")),
                )
            },
        )
        graph, _ = linked(tmp_path)
        [unknown] = graph.unresolved
        assert unknown.subject == f"{TABLE}#Odd" and unknown.reference == "'Orders'[Nope]"
        assert graph.consumer_lineage[TABLE].state is LineageState.PARTIAL

    def test_a_native_query_column(self, tmp_path):
        write_model(
            tmp_path,
            {
                "Orders": table(
                    "Orders",
                    column("Total", "TOTAL"),
                    partition("Orders", native("select amount as total from marts.fct_orders")),
                )
            },
        )
        graph, _ = linked(tmp_path)
        assert consumes(graph, f"{TABLE}#Total") == {f"{ORDERS}#AMOUNT": Confidence.INFERRED}


class TestUnknowns:
    def test_a_whole_file_not_read_is_in_every_review(self, tmp_path):
        write_model(tmp_path, {"Bad": "table Bad\n\tcolumn Not Quoted\n"})
        graph, summary = linked(tmp_path)
        [unknown] = graph.unresolved
        assert unknown.subject == "powerbi:pbi/Shop.SemanticModel/definition/tables/Bad.tmdl"
        assert unknown.reference == "syntax error" and graph.unknown_scope[unknown] is None
        assert summary.unknowns == 1

    def test_the_annotation_file_answers_an_unknown_by_its_file(self, tmp_path):
        write_model(
            tmp_path,
            {
                "R": table("R", column("A"), partition("R", 'Oracle.Database("h")')),
                "Bad": "table Bad\n\tcolumn Not Quoted\n",
            },
        )
        (tmp_path / ".lineagepilot").mkdir()
        (tmp_path / ".lineagepilot" / "lineage.yml").write_text(
            "acknowledged:\n  - file: pbi/Shop.SemanticModel/definition/tables/R.tmdl\n"
            "    reason: Oracle is not dbt's\n"
            "  - file: pbi/Shop.SemanticModel/definition/tables/Bad.tmdl\n    line: 2\n"
            "    reason: known\n",
            encoding="utf-8",
        )
        graph, _ = linked(tmp_path)
        assert not graph.unresolved

    def test_a_declared_consumer_takes_its_nodes_place(self, tmp_path):
        write_model(
            tmp_path,
            {"R": table("R", column("A"), partition("R", 'Oracle.Database("h")'))},
        )
        (tmp_path / ".lineagepilot").mkdir()
        (tmp_path / ".lineagepilot" / "lineage.yml").write_text(
            "consumers:\n  - id: powerbi:table.Shop/R\n    name: R\n    tool: powerbi\n"
            "    consumes: [model.shop.fct_orders]\n"
            "  - id: powerbi:model.Finance\n    name: Finance\n    tool: powerbi\n"
            "    consumes: [model.shop.dim_customers]\n",
            encoding="utf-8",
        )
        graph, summary = linked(tmp_path)
        node = "powerbi:table.Shop/R"
        assert ORDERS in consumes(graph, node)
        assert not graph.unresolved  # the declaration answers the reader's unknowns
        assert graph.nodes["powerbi:model.Finance"].subkind == "semantic_model"
        assert summary.analysed and summary.reason is None


class TestBesideAirflow:
    """LP-otc: the Airflow linker removes the annotation file's unknowns that are its own. Power
    BI's, about a declared consumer, are not, whichever reader links last."""

    def test_the_airflow_linker_keeps_power_bis_annotation_unknowns(self, tmp_path):
        write_model(tmp_path, {"R": table("R", column("A"), partition("R", PARTIAL))})
        (tmp_path / ".lineagepilot").mkdir()
        (tmp_path / ".lineagepilot" / "lineage.yml").write_text(
            "consumers:\n  - id: powerbi:table.Shop/Gone\n    name: Gone\n    tool: powerbi\n"
            "    consumes: [model.shop.not_a_model]\n",
            encoding="utf-8",
        )
        graph, _ = linked(tmp_path)
        before = sorted(u.subject for u in graph.unresolved if u.subject.startswith("powerbi:"))
        assert "powerbi:table.Shop/Gone" in before
        link_airflow(graph, scan_airflow(tmp_path, tmp_path, ["dags"]))
        after = sorted(u.subject for u in graph.unresolved if u.subject.startswith("powerbi:"))
        assert after == before


class TestSummary:
    def test_nothing_found(self, tmp_path):
        graph, summary = linked(tmp_path)
        assert (
            summary.analysed
            and summary.reason == "no Power BI semantic models or reports found in the workspace"
        )
        graph = powerbi_graph()
        summary = link_powerbi(graph, scan_powerbi(tmp_path, tmp_path, ["pbi"]))
        assert not summary.analysed
        assert summary.reason == (
            "no Power BI semantic models or reports were found in pbi; set "
            "lineagePilot.powerbi.paths if "
            "they are elsewhere"
        )

    def test_unlink_and_not_analysed(self):
        graph, _ = linked(f"{FIXTURES}/shop")
        mark_not_analysed(graph, "--no-powerbi was given")
        assert not ours(graph) and not graph.consumer_lineage.get(TABLE)
        reader = PowerBIReader()
        assert reader.summary_json(graph)["reason"] == "--no-powerbi was given"
        unlink_powerbi(graph)
        assert "powerbi" not in graph.readers
        assert reader.summary_json(None) == reader.summary_json(graph)
        assert reader.summary_json(None)["reason"] == "the Power BI files were not read"

    def test_a_project_in_a_folder_of_the_workspace(self):
        graph = powerbi_graph()
        summary = link_powerbi(
            graph, scan_powerbi(f"{FIXTURES}/shop/Shop.Report", f"{FIXTURES}/shop")
        )
        assert summary.consumers == 5
        assert graph.nodes[TABLE].file_path == "../Shop.SemanticModel/definition/tables/Orders.tmdl"

    def test_a_read_that_is_not_well_formed_is_ignored(self):
        graph = powerbi_graph()
        scan: dict[str, Any] = {
            "project": 3,
            "hashes": [],
            "annotations": "x",
            "files": {"tmdl": ["a.tmdl", 1]},
            "paths": ["."],
            "models": [
                {
                    "name": "M",
                    "id": "powerbi:model.M",
                    "file": "a.tmdl",
                    "line": 1,
                    "tables": [
                        {"name": "T", "id": "other:T", "file": "a.tmdl", "line": 1},
                        {
                            "name": "U",
                            "id": "powerbi:table.M/U",
                            "file": "a.tmdl",
                            "line": 1,
                            "reads": [
                                {"parts": [None, None, None], "file": "a.tmdl", "line": 1},
                                {"parts": ["A"], "file": "a.tmdl", "line": 1},
                            ],
                            "unknowns": [
                                {"category": "nope", "reason": "x", "file": "a.tmdl", "line": 1}
                            ],
                            "columns": [
                                {
                                    "name": "C",
                                    "id": "powerbi:table.M/U",
                                    "file": "a.tmdl",
                                    "line": 1,
                                }
                            ],
                        },
                    ],
                },
                {"name": "N", "id": "elsewhere"},
                "junk",
            ],
            "unknowns": [
                {
                    "category": "limit",
                    "reason": "x",
                    "file": "a.tmdl",
                    "line": True,
                    "subject": None,
                },
                {"category": "limit", "reason": "x", "file": "a.tmdl", "line": 1, "subject": "s"},
            ],
            "problems": ["p", 2],
        }
        summary = link_powerbi(graph, scan)
        assert not ours(graph) and not graph.unresolved
        # T and U are tables of M, which reads nothing of the project; N has no file
        assert summary.files == 1 and summary.problems == ("p",) and summary.unlinked == 3
