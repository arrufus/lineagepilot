"""The Lightdash reader behind the reader contract (task 9.5), and the linker's edges."""

from __future__ import annotations

from pathlib import Path

from lightdash_graph import CUSTOMERS, ORDERS, lightdash_graph, write_manifest

from lineagepilot_core.graph.model import LIGHTDASH, EdgeKind, MetadataGraph, ReaderSummary
from lineagepilot_core.readers.contract import Reader
from lineagepilot_core.readers.lightdash.link import link_lightdash
from lineagepilot_core.readers.lightdash.reader import LightdashReader
from lineagepilot_core.readers.registry import reader

READER = LightdashReader()
T = "lightdash:table.orders"


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def reads(graph: MetadataGraph, ref: str) -> dict[str, str]:
    return {e.downstream: e.confidence.value for e in graph.out_edges(ref, (EdgeKind.CONSUMES,))}


class TestTheContract:
    def test_it_is_registered(self):
        assert isinstance(reader(LIGHTDASH), LightdashReader) and isinstance(READER, Reader)
        assert READER.files == "the Lightdash files"

    def test_read_link_unlink(self, tmp_path):
        graph = lightdash_graph()
        before = graph.stats()
        scan = READER.read(tmp_path, tmp_path, ["."], None)
        summary = READER.link(graph, scan)
        assert summary is graph.readers[LIGHTDASH] and T in graph.nodes
        assert READER.summary_json(graph)["consumers"] == 1
        READER.unlink(graph)
        assert graph.stats() == before and LIGHTDASH not in graph.readers

    def test_not_analysed_says_why(self):
        graph = MetadataGraph()
        READER.mark_not_analysed(graph, "the Lightdash files are still being read")
        summary = graph.readers[LIGHTDASH]
        assert isinstance(summary, ReaderSummary) and not summary.analysed

    def test_its_summary_before_any_read(self):
        for graph in (None, MetadataGraph()):
            found = READER.summary_json(graph)
            assert not found["analysed"] and found["reason"] == "the Lightdash files were not read"

    def test_text_from_the_workspace_is_clipped(self):
        graph = MetadataGraph()
        READER.link(graph, {"paths": ["p" * 5000], "problems": ["q" * 5000]})
        found = READER.summary_json(graph)
        assert len(found["paths"][0]) == len(found["problems"][0]) == 4000


class TestEdgeCases:
    def test_a_metric_filter_on_a_dimension_the_table_does_not_have(self, tmp_path):
        graph = lightdash_graph()
        graph.nodes[ORDERS].meta = {
            "metrics": {"m": {"type": "count", "sql": "${id}", "filters": [{"nope": "x"}]}}
        }
        manifest = write_manifest(tmp_path, graph)
        link_lightdash(graph, READER.read(tmp_path, tmp_path, ["."], manifest))
        [found] = [u for u in graph.unresolved if u.subject == f"{T}#m"]
        assert found.reference == "nope"

    def test_sql_that_names_nothing(self, tmp_path):
        graph = lightdash_graph()
        graph.nodes[ORDERS].meta = {"metrics": {"m": {"type": "number", "sql": "1 + 1"}}}
        manifest = write_manifest(tmp_path, graph)
        link_lightdash(graph, READER.read(tmp_path, tmp_path, ["."], manifest))
        assert reads(graph, f"{T}#m") == {}

    def test_a_custom_metric_on_a_base_dimension_and_a_table_calculation(self, tmp_path):
        write(
            tmp_path,
            "charts/c.yml",
            "version: 1\nname: C\nslug: c\nspaceSlug: s\ntableName: orders\nmetricQuery:\n"
            "  exploreName: orders\n  metrics: [buyer_buyers]\n"
            "  additionalMetrics:\n"
            "    - {name: buyers, table: buyer, type: count_distinct, baseDimensionName: name}\n"
            "  tableCalculations:\n"
            "    - {name: x, displayName: X, sql: '${orders.nothing} + ${orders.id}'}\n"
            "chartConfig: {type: table, config: {}}\n",
        )
        graph = lightdash_graph()
        link_lightdash(graph, READER.read(tmp_path, tmp_path, ["."], None))
        assert reads(graph, "lightdash:chart.c")[f"{CUSTOMERS}#name"] == "declared"
        assert reads(graph, "lightdash:chart.c")[f"{ORDERS}#id"] == "declared"
        [found] = [u for u in graph.unresolved if u.subject == "lightdash:chart.c"]
        assert found.reference == "orders.nothing"

    def test_a_long_reason_is_clipped(self, tmp_path):
        record = {
            "category": "sql",
            "reason": "r" * 5000,
            "file": "charts/c.yml",
            "line": 1,
            "subject": None,
        }
        graph = lightdash_graph()
        link_lightdash(graph, {"unknowns": [record]})
        [found] = [u for u in graph.unresolved if u.subject == "lightdash:charts/c.yml"]
        assert "…" in found.reason and len(found.reason) < 4200
