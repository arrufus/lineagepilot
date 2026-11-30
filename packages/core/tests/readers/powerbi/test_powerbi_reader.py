"""The Power BI reader behind the reader contract (task 9.6)."""

from __future__ import annotations

import subprocess
import sys

from powerbi_graph import FIXTURES, powerbi_graph

from lineagepilot_core.graph.model import POWERBI, MetadataGraph, ReaderSummary
from lineagepilot_core.readers.contract import Reader
from lineagepilot_core.readers.powerbi.reader import PowerBIReader
from lineagepilot_core.readers.registry import reader

READER = PowerBIReader()
SHOP = f"{FIXTURES}/shop"


class TestTheContract:
    def test_it_is_registered(self):
        assert isinstance(reader(POWERBI), PowerBIReader) and isinstance(READER, Reader)
        assert READER.option == "powerbiPaths" and READER.default_paths == (".",)
        assert READER.files == "the Power BI files"

    def test_discovery(self):
        assert READER.clean_paths(["pbi", "pbi", "../x", 3]) == ["pbi"]
        assert READER.watch_globs(["."]) == [
            "**/*.tmdl",
            "**/model.bim",
            "**/*.pbir",
            "**/*.Report/**/*.json",
            "**/*.pbix",
        ]
        assert READER.watch_globs(["pbi"])[0] == "pbi/**/*.tmdl"
        table = "pbi/Shop.SemanticModel/definition/tables/Orders.tmdl"
        assert READER.owns(table, ["."]) and READER.owns(table, ["pbi"])
        assert not READER.owns(table, ["elsewhere"])
        assert READER.owns("pbi/Shop.Report/definition/report.json", ["."])
        assert READER.owns("pbi/Shop.pbix", ["."])
        assert not READER.owns("pbi/Shop.Report/StaticResources/x.json", ["."])

    def test_read_link_unlink(self):
        graph = powerbi_graph()
        before = graph.stats()
        scan = READER.read(SHOP, SHOP, ["."], None)
        summary = READER.link(graph, scan)
        assert summary is graph.readers[POWERBI]
        assert READER.summary_json(graph)["consumers"] == 5
        READER.unlink(graph)
        assert graph.stats() == before and POWERBI not in graph.readers

    def test_not_analysed_says_why(self):
        graph = MetadataGraph()
        READER.mark_not_analysed(graph, "the Power BI files are still being read")
        summary = graph.readers[POWERBI]
        assert isinstance(summary, ReaderSummary) and not summary.analysed

    def test_its_summary_before_any_read(self):
        for graph in (None, MetadataGraph()):
            found = READER.summary_json(graph)
            assert not found["analysed"] and found["reason"] == "the Power BI files were not read"

    def test_text_from_the_workspace_is_clipped(self):
        graph = MetadataGraph()
        READER.link(graph, {"paths": ["p" * 5000], "problems": ["q" * 5000]})
        found = READER.summary_json(graph)
        assert len(found["paths"][0]) == len(found["problems"][0]) == 4000

    def test_the_read_is_plain_json_in_a_fresh_interpreter(self):
        """As the reader's child process runs it: the scan's JSON goes back and links the same."""
        code = (
            "import json, sys\n"
            "from lineagepilot_core.readers.powerbi.scan import scan_powerbi\n"
            "sys.stdout.write(json.dumps(scan_powerbi(sys.argv[1], sys.argv[1])))\n"
        )
        done = subprocess.run(
            [sys.executable, "-c", code, SHOP], capture_output=True, text=True, check=True
        )
        import json

        graph = powerbi_graph()
        summary = READER.link(graph, json.loads(done.stdout))
        assert summary.consumers == 5 and summary.unknowns == 0
