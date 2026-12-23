"""The Looker reader behind the reader contract (task 9.2): its setting, unknowns and summary."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from support import copy_impact_shop

from lineagepilot_core.graph.model import (
    LOOKER,
    Confidence,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    ReaderSummary,
    Unresolved,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.parsers.sql_lineage import sqlglot_dialect
from lineagepilot_core.readers.common.categories import explanation
from lineagepilot_core.readers.contract import Reader
from lineagepilot_core.readers.looker.reader import LookerReader
from lineagepilot_core.readers.registry import READERS, reader
from lineagepilot_core.readers.views import reader_summaries

LOOKER_READER = LookerReader()
LIQUID_VIEW = "view: v {\n  sql_table_name: {{ _user_attributes['s'] }}.t ;;\n}\n"


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


class TestRegistry:
    def test_looker_is_the_third_reader(self):
        assert isinstance(reader(LOOKER), LookerReader) and isinstance(LOOKER_READER, Reader)
        assert sorted(READERS) == [
            "airflow",
            "dagster",
            "databricks",
            "dlt",
            "github_actions",
            "lightdash",
            LOOKER,
            "meltano",
            "openlineage",
            "powerbi",
        ]
        assert LOOKER_READER.option == "lookerPaths" and LOOKER_READER.default_paths == (".",)
        assert LOOKER_READER.kinds == frozenset({NodeKind.CONSUMER})
        assert LOOKER_READER.origins == frozenset({Origin.LOOKML})


class TestSettings:
    """``lineagePilot.looker.sqlDialect`` (task 9.3), as the extension contributes it."""

    def test_the_reader_names_it(self):
        assert LOOKER_READER.settings == ("lookerSqlDialect",)

    def test_it_reaches_the_scan(self, tmp_path):
        write(tmp_path, "v.view.lkml", "view: v {\n  sql_table_name: `p.d.t` ;;\n}\n")
        scan = LOOKER_READER.read(tmp_path, tmp_path, ["."], None, {"lookerSqlDialect": "bigquery"})
        assert scan["dialect"] == "bigquery"
        assert LOOKER_READER.read(tmp_path, tmp_path, ["."], None)["dialect"] is None

    def test_each_choice_the_extension_offers_is_a_dialect_sqlglot_knows(self):
        package = Path(__file__).resolve().parents[5] / "extension" / "package.json"
        properties = json.loads(package.read_text(encoding="utf-8"))["contributes"]
        setting = properties["configuration"]["properties"]["lineagePilot.looker.sqlDialect"]
        assert setting["enum"][0] == ""
        for dialect in setting["enum"][1:]:
            assert sqlglot_dialect(dialect) == dialect


class TestDiscovery:
    def test_the_setting_is_cleaned_before_use(self):
        assert LOOKER_READER.clean_paths(["looker", "../escape", "/abs", 7, "**/lookml", "."]) == [
            "looker",
            "**/lookml",
            ".",
        ]

    def test_its_globs_are_its_files_under_each_folder(self):
        assert LOOKER_READER.watch_globs([".", "../escape"]) == [
            "**/*.lkml",
            "**/*.dashboard.lookml",
        ]
        assert LOOKER_READER.watch_globs(["looker"]) == [
            "looker/**/*.lkml",
            "looker/**/*.dashboard.lookml",
        ]

    @pytest.mark.parametrize(
        ("relative", "paths", "owned"),
        [
            ("views/orders.view.lkml", ["."], True),
            ("manifest.lkml", ["."], True),
            ("d/sales.dashboard.lookml", ["."], True),
            ("manifest_lock.lkml", ["."], False),
            ("models/orders.sql", ["."], False),
            ("looker/a.view.lkml", ["looker"], True),
            ("other/a.view.lkml", ["looker"], False),
        ],
    )
    def test_which_files_are_its_own(self, relative, paths, owned):
        assert LOOKER_READER.owns(relative, paths) is owned


class TestUnknowns:
    def test_each_is_at_its_line_with_its_file_s_hash(self, tmp_path):
        write(tmp_path, "views/v.view.lkml", LIQUID_VIEW)
        graph = MetadataGraph()
        summary = LOOKER_READER.link(graph, LOOKER_READER.read(tmp_path, tmp_path, ["."], None))
        assert summary.unknowns == 1 and summary.files == 1 and summary.consumers == 0
        [found] = graph.unresolved
        assert found.subject == "looker:view.v" and found.reference == "Liquid"
        assert found.reason.startswith("views/v.view.lkml:2: sql_table_name uses Liquid, {{ ")
        assert found.reason.endswith(explanation("liquid"))
        assert found.evidence.origin is Origin.LOOKML
        assert found.evidence.location.path == "views/v.view.lkml"
        assert found.evidence.location.start_line == 1
        assert found.evidence.artifact.sha256 and len(found.evidence.artifact.sha256) == 64

    def test_one_about_a_file_is_about_the_file(self, tmp_path):
        """Named with the tool, so the review lists it with Looker's (task 9.3)."""
        write(tmp_path, "broken.view.lkml", "view: a {\n}\n}\n")
        graph = MetadataGraph()
        LOOKER_READER.link(graph, LOOKER_READER.read(tmp_path, tmp_path, ["."], None))
        [found] = graph.unresolved
        assert found.subject == "looker:broken.view.lkml" and found.reference == "syntax error"
        assert "broken.view.lkml:3: LookML that cannot be parsed" in found.reason

    def test_paths_are_relative_to_the_dbt_project(self, tmp_path):
        write(tmp_path, "dbt/dbt_project.yml", "name: shop\n")
        write(tmp_path, "looker/v.view.lkml", LIQUID_VIEW)
        graph = MetadataGraph()
        scan = LOOKER_READER.read(tmp_path / "dbt", tmp_path, ["."], None)
        LOOKER_READER.link(graph, scan)
        [found] = graph.unresolved
        assert found.evidence.location.path == "../looker/v.view.lkml"
        assert found.reason.startswith("../looker/v.view.lkml:2:")

    @pytest.mark.parametrize(
        ("entry", "answered"),
        [
            ("{file: views/v.view.lkml, line: 2}", True),
            ("{file: views/v.view.lkml}", True),
            ("{file: views/v.view.lkml, line: 3}", False),
            ("{file: other.view.lkml}", False),
            ("{file: views/v.view.lkml, dag_id: x}", False),
            ("{task_id: v}", False),
        ],
    )
    def test_the_annotation_file_answers_one_by_file_and_line(self, tmp_path, entry, answered):
        write(tmp_path, "dbt_project.yml", "name: shop\n")
        write(tmp_path, "views/v.view.lkml", LIQUID_VIEW)
        write(tmp_path, ".lineagepilot/lineage.yml", f"version: 1\nacknowledged:\n  - {entry}\n")
        graph = MetadataGraph()
        summary = LOOKER_READER.link(graph, LOOKER_READER.read(tmp_path, tmp_path, ["."], None))
        assert summary.unknowns == (0 if answered else 1)

    def test_a_malformed_unknown_is_not_trusted(self):
        graph = MetadataGraph()
        good = {"category": "liquid", "reason": "r", "file": "a.lkml", "line": 1, "subject": None}
        LOOKER_READER.link(
            graph,
            {
                "unknowns": [
                    good,
                    {**good, "category": "nonsense"},
                    {**good, "line": True},
                    {**good, "line": "1"},
                    {**good, "file": ""},
                    {**good, "subject": "dagster:x"},
                    {**good, "subject": 3},
                    {**good, "reason": None},
                    "not a record",
                ],
                "annotations": {"acknowledged": "x"},
            },
        )
        assert len(graph.unresolved) == 1


class TestLifecycle:
    def test_read_link_unlink(self, tmp_path):
        root = copy_impact_shop(tmp_path / "impact_shop")
        write(root, "looker/manifest.lkml", 'project_name: "shop"\n')
        write(root, "looker/orders.view.lkml", LIQUID_VIEW)
        graph = index_project(root).graph
        before = graph.stats()
        scan = LOOKER_READER.read(root, root, LOOKER_READER.default_paths, None)
        assert scan["tool"] == LOOKER and scan["project"] == "." and scan["paths"] == ["."]
        summary = LOOKER_READER.link(graph, scan)
        assert summary is graph.readers[LOOKER] and summary.analysed and summary.files == 2
        assert summary.unknowns == 1
        LOOKER_READER.unlink(graph)
        assert graph.stats() == before and LOOKER not in graph.readers

    def test_nothing_found_says_where_it_looked(self, tmp_path):
        graph = MetadataGraph()
        summary = LOOKER_READER.link(graph, LOOKER_READER.read(tmp_path, tmp_path, ["."], None))
        assert summary.analysed and summary.files == 0
        assert summary.reason == "no LookML files found in the workspace"

    def test_folders_someone_chose_that_hold_nothing_are_not_analysed(self, tmp_path):
        graph = MetadataGraph()
        summary = LOOKER_READER.link(graph, LOOKER_READER.read(tmp_path, tmp_path, ["bi"], None))
        assert not summary.analysed and summary.reason == (
            "no LookML files were found in bi; set lineagePilot.looker.paths if they are elsewhere"
        )

    def test_unlink_takes_out_its_nodes_and_unknowns_only(self):
        graph = MetadataGraph()
        graph.add_node(Node(id="looker:view.x", kind=NodeKind.CONSUMER, name="x", tool=LOOKER))
        graph.add_node(Node(id="airflow:d", kind=NodeKind.PIPELINE, name="d", tool="airflow"))
        for origin in (Origin.LOOKML, Origin.DAGSTER_DEFS):
            graph.add_unresolved(
                Unresolved(
                    subject="s",
                    reference=origin.value,
                    reason="r",
                    evidence=Evidence(origin=origin, confidence=Confidence.HEURISTIC),
                )
            )
        LOOKER_READER.unlink(graph)
        assert list(graph.nodes) == ["airflow:d"]
        assert [u.reference for u in graph.unresolved] == ["dagster_defs"]

    def test_not_analysed_says_why(self):
        graph = MetadataGraph()
        LOOKER_READER.mark_not_analysed(graph, "the LookML files are still being read")
        summary = graph.readers[LOOKER]
        assert isinstance(summary, ReaderSummary) and not summary.analysed
        assert summary.reason == "the LookML files are still being read"


class TestSummaryJson:
    def test_as_the_protocol_has_it(self):
        graph = MetadataGraph()
        LOOKER_READER.link(
            graph, {"paths": ["."], "files": {"lookml": ["a.lkml"]}, "problems": ["p"]}
        )
        assert LOOKER_READER.summary_json(graph) == {
            "tool": LOOKER,
            "analysed": True,
            "reason": None,
            "paths": ["."],
            "files": 1,
            "pipelines": 0,
            "tasks": 0,
            "consumers": 0,
            "links": 0,
            "unknowns": 0,
            "opaqueTasks": 0,
            "unlinked": 0,
            "problems": ["p"],
            "export": None,
        }

    def test_before_any_read(self):
        for graph in (None, MetadataGraph()):
            found = LOOKER_READER.summary_json(graph)
            assert not found["analysed"] and found["reason"] == "the LookML files were not read"

    def test_text_from_the_workspace_is_clipped(self):
        graph = MetadataGraph()
        LOOKER_READER.link(graph, {"paths": ["p" * 5000], "problems": ["q" * 5000]})
        found = LOOKER_READER.summary_json(graph)
        assert len(found["paths"][0]) == len(found["problems"][0]) == 4000


class TestInTheReview:
    def test_it_is_listed_with_consumers_once_it_has_read(self):
        graph = MetadataGraph()
        assert reader_summaries(graph, {NodeKind.CONSUMER}) == []
        LOOKER_READER.mark_not_analysed(graph, "not yet")
        assert [s["tool"] for s in reader_summaries(graph, {NodeKind.CONSUMER})] == [LOOKER]
