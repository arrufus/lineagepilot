"""The reader contract and the registry (task 7.3), with Airflow as the first reader."""

from __future__ import annotations

import pytest
from support import copy_impact_shop

from lineagepilot_core.graph.model import AIRFLOW, MetadataGraph, NodeKind, Origin
from lineagepilot_core.indexer import index_project
from lineagepilot_core.parsers.data_flow_annotations import PIPELINE_TOOLS
from lineagepilot_core.readers.airflow.reader import AirflowReader
from lineagepilot_core.readers.common.scan_file import ScanFile, write_scan
from lineagepilot_core.readers.contract import Reader
from lineagepilot_core.readers.registry import (
    CONSUMER_READERS,
    PIPELINE_READERS,
    READERS,
    reader,
)
from lineagepilot_core.snapshot import to_dict


class Minimal:
    """A reader for a tool with nothing in it: what any reader has to declare."""

    tool = "minimal"
    option = "minimalPaths"
    default_paths = ("minimal",)
    files = "the minimal files"
    kinds = frozenset({NodeKind.CONSUMER})
    origins = frozenset()

    def clean_paths(self, paths):
        return [p for p in paths if isinstance(p, str)]

    def watch_globs(self, paths):
        return [f"{p}/**" for p in paths]

    def owns(self, relative, paths):
        return any(relative.startswith(f"{p}/") for p in paths)

    def files_read(self, scan):
        return []

    def read(self, project_root, workspace, paths, manifest):
        return {}

    def link(self, graph, scan):
        return None

    def link_in_steps(self, graph, scan, reading=None):
        yield

    def unlink(self, graph):
        pass

    def mark_not_analysed(self, graph, reason):
        pass

    def summary_json(self, graph):
        return {}


class TestRegistry:
    def test_every_reader_keeps_the_contract_under_its_own_tool(self):
        assert READERS
        for tool, found in READERS.items():
            assert isinstance(found, Reader) and found.tool == tool and reader(tool) is found
            assert found.option and found.files and found.default_paths

    def test_airflow_is_the_first_reader(self):
        assert isinstance(reader(AIRFLOW), AirflowReader)
        assert reader(AIRFLOW).option == "dagFolders"

    def test_a_tool_with_no_reader_is_an_error(self):
        with pytest.raises(KeyError):
            reader("no_such_tool")

    def test_a_reader_is_anything_that_keeps_the_contract(self):
        assert isinstance(Minimal(), Reader)
        no_link = type("NoLink", (), {k: v for k, v in vars(Minimal).items() if k != "link"})
        assert not isinstance(no_link(), Reader)


class TestAirflowDiscovery:
    AIRFLOW = AirflowReader()

    def test_the_setting_is_cleaned_before_use(self):
        found = self.AIRFLOW.clean_paths(["dags", "../escape", "/abs", 7, "C:/x", "a/**/dags"])
        assert found == ["dags", "a/**/dags"]

    def test_its_globs_are_python_files_under_each_folder(self):
        assert self.AIRFLOW.watch_globs(["dags", "../escape"]) == ["dags/**/*.py"]

    def test_the_whole_workspace_is_watched_as_the_other_readers_watch_it(self):
        # LP-33j: ./**/*.py may match nothing
        assert self.AIRFLOW.watch_globs(["."]) == ["**/*.py"]

    def test_the_setting_is_bounded_as_every_readers_is(self):
        # LP-33j: a workspace's own settings choose the folders, and each is walked and watched
        many = [f"team{i}/**/dags" for i in range(1000)]
        assert self.AIRFLOW.clean_paths(many) == many[:50]
        assert self.AIRFLOW.clean_paths(["dags", "dags", "x", "dags"]) == ["dags", "x"]
        assert len(self.AIRFLOW.watch_globs(many)) == 50

    @pytest.mark.parametrize(
        ("relative", "owned"),
        [
            ("dags/d.py", True),
            ("dags/sub/d.py", True),
            ("team/dags/d.py", False),
            ("dags/d.txt", False),
            ("other/d.py", False),
        ],
    )
    def test_which_files_are_its_own(self, relative, owned):
        assert self.AIRFLOW.owns(relative, ["dags"]) is owned

    def test_a_pattern_finds_folders_anywhere(self):
        assert self.AIRFLOW.owns("team/dags/d.py", list(self.AIRFLOW.default_paths))


class TestAirflowLifecycle:
    def test_read_link_unlink(self, tmp_path):
        root = copy_impact_shop(tmp_path / "impact_shop")
        graph = index_project(root).graph
        before = graph.stats()
        airflow = reader(AIRFLOW)
        scan = airflow.read(root, root, airflow.default_paths, None)
        summary = airflow.link(graph, scan)
        assert summary is graph.readers[AIRFLOW] and summary.analysed and summary.dags
        airflow.unlink(graph)
        assert graph.stats() == before and AIRFLOW not in graph.readers

    def test_not_analysed_says_why(self):
        graph = MetadataGraph()
        reader(AIRFLOW).mark_not_analysed(graph, "the DAG files are still being read")
        summary = graph.readers[AIRFLOW]
        assert not summary.analysed and summary.reason == "the DAG files are still being read"


class TestWhatDependsOnTheReaders:
    """LP-pd4: what depends on which readers there are is worked out from the registry, so a new
    reader is in it without anyone remembering to add it. A list written by hand missed Power BI,
    which lost its unknowns (LP-otc)."""

    def test_every_reader_reads_pipelines_or_consumers(self):
        assert PIPELINE_READERS | CONSUMER_READERS == set(READERS)
        assert AIRFLOW in PIPELINE_READERS

    def test_the_annotation_file_takes_each_readers_entries_where_it_links_them(self):
        """A reader of pipelines' tasks are declared under ``pipelines``, and a reader of
        consumers' under ``consumers``, which refuses a tool that runs pipelines."""
        assert PIPELINE_READERS <= PIPELINE_TOOLS
        assert not CONSUMER_READERS & PIPELINE_TOOLS

    @pytest.mark.parametrize("tool", sorted(set(READERS) - {AIRFLOW}))
    def test_what_is_declared_for_a_reader_is_its_own_whichever_links_last(self, tool, tmp_path):
        """The Airflow reader links the annotation file's entries for a tool with no reader, and
        takes out its own again when it links: never another reader's, which links its own."""
        root = copy_impact_shop(
            tmp_path / "shop",
            dagster=True,
            bi=True,
            databricks=True,
            github=True,
            dlt=True,
            meltano=True,
            openlineage=True,
        )
        gone = "model.impact_shop.not_a_model"
        if tool in PIPELINE_READERS:
            entry = (
                f"pipelines:\n  - pipeline_id: declared\n    tool: {tool}\n"
                f"    tasks:\n      - {{task_id: t, consumes: [{gone}]}}\n"
            )
        else:
            entry = f"consumers:\n  - {{id: {tool}:declared, tool: {tool}, consumes: [{gone}]}}\n"
        (root / ".lineagepilot").mkdir()
        (root / ".lineagepilot" / "lineage.yml").write_text(entry, encoding="utf-8")
        manifest = root / "target" / "manifest.json"
        graph = index_project(root).graph
        found = READERS[tool]
        found.link(graph, found.read(root, root, found.default_paths, manifest))

        def declared():
            """The declared nodes, as the reader linked them, a pipeline with its task or a
            consumer, and their unknowns."""
            nodes = [n for n in graph.nodes.values() if n.id.startswith(f"{tool}:declared")]
            unknowns = sorted(
                (u.subject, u.reference)
                for u in graph.unresolved
                if u.evidence.origin is Origin.ANNOTATION and u.subject.startswith(f"{tool}:")
            )
            return nodes, unknowns

        before = declared()
        nodes, unknowns = before
        assert nodes and unknowns, before
        assert all(gone in reference for _, reference in unknowns), unknowns
        airflow = READERS[AIRFLOW]
        airflow.link(graph, airflow.read(root, root, airflow.default_paths, manifest))
        assert declared() == before
        # Nor does it take them out when it is turned off
        airflow.mark_not_analysed(graph, "the Airflow reader is off")
        assert declared() == before


@pytest.fixture(scope="module")
def shop(tmp_path_factory):
    """The impact shop with every reader's files, and each reader's scan of them."""
    root = tmp_path_factory.mktemp("shop") / "impact_shop"
    copy_impact_shop(
        root,
        dagster=True,
        bi=True,
        databricks=True,
        github=True,
        dlt=True,
        meltano=True,
        openlineage=True,
    )
    manifest = root / "target" / "manifest.json"
    scans = {t: r.read(root, root, r.default_paths, manifest) for t, r in READERS.items()}
    return root, scans


class TestFilesRead:
    """LP-3wq: the server watches the folders of the files each scan read, so that deleting or
    renaming one reads them again."""

    @pytest.mark.parametrize("tool", sorted(READERS))
    def test_a_scan_says_which_files_it_read(self, shop, tool, tmp_path):
        root, scans = shop
        found = READERS[tool]
        read = found.files_read(scans[tool])
        assert read  # the fixture has files for every reader
        for relative in read:
            assert (root / relative).is_file() and "\\" not in relative, relative
            assert found.owns(relative, found.default_paths), relative
        # As the server reads it, from the scan's file
        write_scan(scans[tool], tmp_path / "scan.json")
        assert found.files_read(ScanFile((tmp_path / "scan.json").read_bytes())) == read

    def test_a_scan_without_them_read_none(self):
        for found in READERS.values():
            assert found.files_read({}) == [] and found.files_read({"files": 1, "hashes": []}) == []


class TestLinkingInSteps:
    """LP-qji: the language server links a step at a time, between requests, and until the last
    step the reader says its files are still being read."""

    READING = "the files are still being read"

    def steps(self, found, graph, scan) -> tuple[int, object]:
        """Every step of a link, checking what the graph says between them."""
        steps = found.link_in_steps(graph, scan, self.READING)
        taken = 0
        while True:
            try:
                next(steps)
            except StopIteration as done:
                return taken, done.value
            taken += 1
            pending = found.summary_json(graph)
            assert (pending["analysed"], pending["reason"]) == (False, self.READING)

    @pytest.mark.parametrize("tool", sorted(READERS))
    def test_a_link_in_steps_is_the_link(self, shop, tool):
        root, scans = shop
        found = READERS[tool]
        expected = index_project(root).graph
        whole = found.link(expected, scans[tool])
        assert whole.analysed and whole.links  # the fixture has something for every reader
        graph = index_project(root).graph
        taken, summary = self.steps(found, graph, scans[tool])
        assert taken > 3
        assert summary == whole and graph.readers[tool] == whole
        assert graph.stats() == expected.stats()
        # Again, over the first: what it added is taken out a few nodes at a step
        taken, summary = self.steps(found, graph, scans[tool])
        assert summary == whole and graph.stats() == expected.stats()

    @pytest.mark.parametrize("tool", sorted(READERS))
    def test_a_link_from_its_file_is_the_link(self, shop, tool, tmp_path):
        """LP-ey9: the language server links a scan from its file, each list decoded a batch at
        a time as the linker takes it: here, a record at a time."""
        root, scans = shop
        found = READERS[tool]
        expected = index_project(root).graph
        whole = found.link(expected, scans[tool])
        path = tmp_path / "scan.json"
        write_scan(scans[tool], path, batch_bytes=1)
        graph = index_project(root).graph
        taken, summary = self.steps(found, graph, ScanFile(path.read_bytes()))
        assert summary == whole and graph.readers.get(tool) == expected.readers.get(tool)
        assert graph.airflow == expected.airflow
        assert to_dict(graph) == to_dict(expected)
        assert graph.unknown_scope == expected.unknown_scope
