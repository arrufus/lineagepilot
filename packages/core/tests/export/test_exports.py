"""Exports: one regression test per bug, escaping helpers, scope and determinism."""

from __future__ import annotations

import json
from dataclasses import asdict
from xml.etree import ElementTree as ET

import pydot
import pytest
from support import project_config

from lineagepilot_core.analysis.pii import pii_index
from lineagepilot_core.export import (
    ExportFormat,
    export_graph,
    graph_view,
    pii_inventory_csv,
    pii_inventory_markdown,
    safe_filename,
)
from lineagepilot_core.export.escape import (
    csv_cell,
    cypher_string,
    dot_string,
    markdown_cell,
    mermaid_label,
    xml_text,
)
from lineagepilot_core.export.graph import ExportEdge, ExportNode, GraphView, to_json
from lineagepilot_core.graph import build_dbt_graph
from lineagepilot_core.graph.column_lineage import add_column_lineage, compiled_sql
from lineagepilot_core.parsers import DbtParser

WIPE = 'x"}) RETURN 1; MATCH (n) DETACH DELETE n; MATCH (a {urn: "y'


def hostile(name: str, node_id: str = "model.p.x", layer: str | None = None) -> GraphView:
    return GraphView(nodes=[ExportNode(id=node_id, kind="model", name=name, layer=layer)])


def test_lp_auw_cypher_cannot_be_broken_out_of():
    output = export_graph(hostile(WIPE, node_id=WIPE), "cypher")
    constraint, merge = output.splitlines()  # two statements, nothing injected
    assert constraint.startswith("CREATE CONSTRAINT")
    literal = merge.removeprefix("MERGE (n:LineagePilot {id: ").split("}) SET")[0]
    assert json.loads(literal) == WIPE  # the payload is one string value
    assert cypher_string('a"b\\\n\u00e9') == '"a\\"b\\\\\\n\\u00e9"'


def test_lp_aml_csv_formulas_are_inert():
    for formula in ('=HYPERLINK("http://evil")', "+1", "-1+1", "@SUM(A1)", "\tx", "\rx"):
        assert csv_cell(formula) == "'" + formula
    assert csv_cell("customer_email") == "customer_email"
    assert csv_cell("\x00=1") == "'=1"  # NUL dropped first, then the formula neutralised


def test_lp_aml_markdown_has_no_live_html_or_links():
    cell = markdown_cell("<img src=x onerror=alert(1)> [click](http://evil) a|b\nc")
    assert "<" not in cell and ">" not in cell and "\n" not in cell
    assert "\\[click\\]\\(http://evil\\)" in cell
    assert "a\\|b c" in cell


def test_lp_l1s_graphml_cannot_inject_elements():
    payload = '</data></node><node id="evil"/>'
    root = ET.fromstring(export_graph(hostile(payload, layer=payload), "graphml"))
    nodes = root.findall("{http://graphml.graphdrawing.org/xmlns}graph/{*}node")
    assert len(nodes) == 1


def test_lp_l1s_dot_ids_are_generated_and_strings_escaped():
    payload = '"]; evil [label="x"]; n0 -> evil;'
    output = export_graph(hostile(payload, layer="a\\Nb"), "dot")
    (graph,) = pydot.graph_from_dot_data(output)
    (cluster,) = graph.get_subgraphs()
    assert [n.get_name() for n in cluster.get_nodes()] == ["n0"]  # no "evil" node
    assert graph.get_edges() == []
    assert dot_string('a"b\\c\nd') == '"a\\"b\\\\c\\nd"'
    assert 'label="a\\\\Nb"' in output  # no \N escString


def test_lp_l1s_mermaid_cannot_add_lines_or_directives():
    output = export_graph(hostile("a\nclick n0 call alert(1)\n%%{init: {}}%%"), "mermaid")
    assert "\nclick" not in output and "%%" not in output
    assert mermaid_label('a"b') == '"a#34;b"'


def test_lp_l1s_file_names():
    assert safe_filename('../../etc/passwd";x', "dot") == "etc_passwd_x.dot"
    assert safe_filename("Model: Orders (v2)", ".json") == "Model_Orders_v2.json"
    assert safe_filename("", "mmd") == "export.mmd"
    assert safe_filename("x" * 300, "dot") == "x" * 100 + ".dot"
    assert safe_filename("x", "") == "x"


def test_xml_text_drops_what_xml_cannot_carry():
    assert xml_text("a\x00b\x1fc￾d\r\ne") == "abcd\ne"


@pytest.fixture(scope="module")
def pilot():
    result = DbtParser().parse(project_config("pilot-1.12"))
    graph = build_dbt_graph(result)
    add_column_lineage(graph, compiled_sql(result))
    return graph


def test_graph_view_of_the_whole_project(pilot):
    view = graph_view(pilot)
    assert {n.kind for n in view.nodes} == {"model", "seed", "source", "consumer"}
    assert {e.kind for e in view.edges} == {"depends_on", "consumes"}
    assert sum(e.kind == "depends_on" for e in view.edges) == 14
    # The semantic layer: 3 semantic models read their marts, 4 metrics and a saved query read
    # them and each other, and the saved query groups by a semantic model's dimension
    assert sum(e.kind == "consumes" for e in view.edges) == 10


def test_graph_view_scope_columns_and_relations(pilot):
    scope = ["model.pilot_shop.customers", "model.pilot_shop.stg_customers"]
    view = graph_view(pilot, scope, columns=True, relations=True)
    kinds = {e.kind for e in view.edges}
    assert kinds == {"depends_on", "derives", "has_column", "materialises"}
    assert {n.kind for n in view.nodes} == {"model", "column", "relation"}
    derives = [e for e in view.edges if e.kind == "derives"]
    assert (
        "model.pilot_shop.stg_customers#customer_id",
        "model.pilot_shop.customers#customer_id",
    ) in {(e.upstream, e.downstream) for e in derives}
    with pytest.raises(KeyError):
        graph_view(pilot, ["model.pilot_shop.nope"])


@pytest.mark.parametrize("fmt", list(ExportFormat))
def test_every_format_is_deterministic(pilot, fmt):
    view = graph_view(pilot)
    first = export_graph(view, fmt)
    assert first == export_graph(graph_view(pilot), fmt.value)
    assert first.endswith("\n")
    assert fmt.extension


def test_json_export_shape(pilot):
    data = json.loads(export_graph(graph_view(pilot), ExportFormat.JSON))
    assert (data["format"], data["version"]) == ("lineagepilot-graph", 1)
    assert data["nodes"][0].keys() == {
        "id",
        "kind",
        "name",
        "layer",
        "domain",
        "owner",
        "file_path",
        "tool",
        "subkind",
    }
    assert data["edges"][0].keys() == {
        "kind",
        "upstream",
        "downstream",
        "confidence",
        "transformation",
        "origins",
    }


def test_each_node_has_its_tool_and_subkind_and_each_edge_its_origins(pilot):
    """LP-5vm: a consumer is told apart by more than its ID, and an edge says where its evidence
    was read from."""
    view = graph_view(pilot, columns=True)
    metric = next(n for n in view.nodes if n.id == "metric.pilot_shop.revenue")
    assert (metric.kind, metric.tool, metric.subkind) == ("consumer", "dbt_semantic", "metric")
    model = next(n for n in view.nodes if n.id == "model.pilot_shop.orders")
    assert (model.tool, model.subkind) == (None, None)
    by_kind = {e.kind: e.origins for e in view.edges}
    assert by_kind["depends_on"] == ("manifest",)
    assert by_kind["derives"] == ("compiled_sql",)
    assert by_kind["has_column"] == ()
    data = json.loads(export_graph(view, ExportFormat.JSON))
    found = next(n for n in data["nodes"] if n["id"] == "metric.pilot_shop.revenue")
    assert (found["tool"], found["subkind"]) == ("dbt_semantic", "metric")
    assert {tuple(e["origins"]) for e in data["edges"]} >= {("manifest",), ("compiled_sql",)}


def test_graphml_and_cypher_carry_them_too():
    view = GraphView(
        nodes=[
            ExportNode(id="a", kind="task", name="a", tool="airflow", subkind="task"),
            ExportNode(id="b", kind="model", name="b"),
        ],
        edges=[
            ExportEdge("orchestrates", "a", "b", "inferred", None, ("annotation", "dag_static"))
        ],
    )
    ns = {"g": "http://graphml.graphdrawing.org/xmlns"}
    root = ET.fromstring(export_graph(view, ExportFormat.GRAPHML))
    task = root.find("g:graph/g:node[@id='a']", ns)
    assert task.find("g:data[@key='n_tool']", ns).text == "airflow"
    assert task.find("g:data[@key='n_subkind']", ns).text == "task"
    assert root.find("g:graph/g:node[@id='b']/g:data[@key='n_tool']", ns) is None
    edge = root.find("g:graph/g:edge", ns)
    assert edge.find("g:data[@key='e_origins']", ns).text == "annotation,dag_static"
    cypher = export_graph(view, ExportFormat.CYPHER)
    assert 'tool: "airflow", subkind: "task"' in cypher
    assert 'origins: "annotation,dag_static"' in cypher


def test_json_export_is_what_it_was_with_every_mapping_made_first(pilot):
    """LP-8as: each node and edge is made a mapping only as it is written, and the text is the
    same, byte for byte."""
    view = graph_view(pilot, columns=True)
    whole = {
        "format": "lineagepilot-graph",
        "version": 1,
        "nodes": [asdict(n) for n in view.nodes],
        "edges": [asdict(e) for e in view.edges],
    }
    expected = json.dumps(whole, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    assert export_graph(view, ExportFormat.JSON) == expected
    # The language server's, without its last line break (LP-1uhu)
    assert to_json(view, end="") == expected[:-1]
    view.nodes.append(ExportNode(id="x", kind="model", name="naïve ✓"))
    assert '"name": "naïve ✓"' in export_graph(view, ExportFormat.JSON)
    view.nodes.append(object())
    with pytest.raises(TypeError, match="object is not exported"):
        export_graph(view, ExportFormat.JSON)


def test_cypher_skips_unknown_kinds():
    view = GraphView(nodes=[ExportNode(id="x", kind="mystery", name="x")])
    assert export_graph(view, "cypher").count("MERGE") == 0


def test_pii_inventory_exports(write_json, manifest_of):
    manifest = manifest_of("pilot-1.12")
    staging = manifest["nodes"]["model.pilot_shop.stg_customers"]["columns"]
    staging["customer_name"] = {"name": "customer_name", "meta": {"pii": "name"}}
    graph = build_dbt_graph(DbtParser().parse({"manifest_path": str(write_json(manifest))}))
    index = pii_index(graph)
    csv_text = pii_inventory_csv(graph, index)
    assert csv_text.splitlines()[0] == (
        '"node","column","pii_types","basis","confidence","severity","masked","layer","origins"'
    )
    assert (
        '"model.pilot_shop.stg_customers","customer_name","name","tag","declared","high","no",'
        '"silver",""' in csv_text
    )
    markdown = pii_inventory_markdown(graph, index)
    assert markdown.startswith("# PII inventory\n")
    assert "not verified exposure" in markdown
    assert "| name |" in markdown
    # customers is downstream of the PII and its column lineage was never computed
    assert "model.pilot\\_shop.customers: column lineage not computed" in markdown


def test_an_empty_inventory():
    from lineagepilot_core.analysis.pii import PIIIndex
    from lineagepilot_core.graph import MetadataGraph

    markdown = pii_inventory_markdown(MetadataGraph(), PIIIndex())
    assert "0 columns in 0 nodes." in markdown and "|" not in markdown
