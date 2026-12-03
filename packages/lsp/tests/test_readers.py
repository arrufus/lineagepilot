"""The server runs any reader the same way (task 7.3): the watch, the options and the worker.

A second reader is registered for each test, beside Airflow, so nothing here depends on what
Airflow's reader does.
"""

from __future__ import annotations

import io
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from lineagepilot_core.graph.model import MetadataGraph, Node, NodeKind
from lineagepilot_core.readers.registry import READERS

from lineagepilot_lsp import worker
from lineagepilot_lsp.project import read_project
from lineagepilot_lsp.readers import ReaderRunner, ReaderStage
from lineagepilot_lsp.server import LineagePilotServer, Options
from lineagepilot_lsp.watch import ALL_READERS, Change, classify, watchers


class FakeReader:
    """Reads ``*.fake`` files below its folders, and says which it found."""

    tool = "fake"
    option = "fakePaths"
    default_paths = ("pipelines",)
    files = "the fake files"

    def clean_paths(self, paths):
        return [p for p in paths if isinstance(p, str) and ".." not in p]

    def watch_globs(self, paths):
        return [f"{p}/**/*.fake" for p in self.clean_paths(paths)]

    def owns(self, relative, paths):
        return relative.endswith(".fake") and any(
            relative.startswith(f"{p}/") for p in self.clean_paths(paths)
        )

    def read(self, project_root, workspace, paths, manifest):
        found = sorted(
            p.relative_to(workspace).as_posix()
            for folder in paths
            for p in (Path(workspace) / folder).rglob("*.fake")
        )
        return {"files": found, "manifest": manifest}

    def link(self, graph, scan):
        return None

    def unlink(self, graph):
        pass

    def mark_not_analysed(self, graph, reason):
        pass


@pytest.fixture
def fake(monkeypatch):
    monkeypatch.setitem(READERS, "fake", FakeReader())
    return READERS["fake"]


@pytest.fixture
def project(tmp_path):
    root = tmp_path / "dbt"
    root.mkdir()
    (root / "dbt_project.yml").write_text("name: shop\n")
    return read_project(root)


PATHS = {"airflow": ["dags"], "fake": ["pipelines", "../escape"]}


class TestWatch:
    def test_each_reader_has_its_globs_watched_in_the_workspace(self, fake, project, tmp_path):
        found = {
            (w.glob_pattern.base_uri, w.glob_pattern.pattern)
            for w in watchers(project, tmp_path, PATHS)
        }
        assert (tmp_path.as_uri(), "dags/**/*.py") in found
        assert (tmp_path.as_uri(), "pipelines/**/*.fake") in found
        assert not any("escape" in pattern for _, pattern in found)

    def test_a_changed_file_is_read_again_by_the_reader_that_owns_it(self, fake, project, tmp_path):
        def change(path):
            return classify(project, tmp_path, PATHS, tmp_path / path)

        assert change("pipelines/a/x.fake") == (Change.READERS, "fake")
        assert change("dags/d.py") == (Change.READERS, "airflow")
        assert change("pipelines/x.py") is None
        assert change("dbt/.lineagepilot/lineage.yml") == (Change.READERS, ALL_READERS)

    def test_a_file_two_readers_own_is_read_again_by_all(self, fake, project, tmp_path):
        both = {"airflow": ["shared"], "fake": ["shared"]}
        fake.owns = lambda relative, paths: relative.startswith("shared/")
        assert classify(project, tmp_path, both, tmp_path / "shared" / "d.py") == (
            Change.READERS,
            ALL_READERS,
        )


class TestOptions:
    def test_every_reader_gets_its_defaults(self, fake):
        options = Options.from_json({})
        assert options.reader_paths == {
            "airflow": ["**/dags"],
            "dagster": ["."],
            "fake": ["pipelines"],
            "lightdash": ["."],
            "looker": ["."],
            "powerbi": ["."],
        }

    def test_each_reader_has_its_own_option(self, fake):
        options = Options.from_json(
            {
                "dagFolders": ["orchestration"],
                "dagsterPaths": ["defs"],
                "fakePaths": ["x", 3],
                "lookerPaths": ["bi"],
                "lightdashPaths": ["lightdash"],
                "powerbiPaths": ["pbi"],
            }
        )
        assert options.reader_paths == {
            "airflow": ["orchestration"],
            "dagster": ["defs"],
            "fake": ["x"],
            "lightdash": ["lightdash"],
            "looker": ["bi"],
            "powerbi": ["pbi"],
        }

    def test_a_malformed_option_keeps_the_default(self, fake):
        assert Options.from_json({"fakePaths": "x"}).reader_paths["fake"] == ["pipelines"]

    def test_a_readers_other_settings(self, fake):
        """Only those it names in ``settings``, and only strings (task 9.3)."""
        fake.settings = ("fakeMode",)
        options = Options.from_json(
            {"lookerSqlDialect": "bigquery", "fakeMode": 3, "otherSetting": "x"}
        )
        assert options.reader_settings == {"looker": {"lookerSqlDialect": "bigquery"}}
        assert Options.from_json({"fakeMode": "fast"}).reader_settings == {
            "fake": {"fakeMode": "fast"}
        }
        assert Options.from_json({}).reader_settings == {}


class TestRunner:
    def test_it_sends_the_readers_settings(self, project, tmp_path):
        runner = ReaderRunner(
            READERS["looker"],
            project,
            tmp_path,
            ["."],
            tmp_path / "out",
            lambda: None,
            settings={"lookerSqlDialect": "snowflake"},
        )
        body = runner.request_body(tmp_path / "scan.json")
        assert body["tool"] == "looker" and body["settings"] == {"lookerSqlDialect": "snowflake"}

    def test_and_none_when_there_are_none(self, project, tmp_path):
        runner = ReaderRunner(
            READERS["looker"], project, tmp_path, ["."], tmp_path / "out", lambda: None
        )
        assert "settings" not in runner.request_body(tmp_path / "scan.json")


class RaisingReader(FakeReader):
    """Its linker has a bug: it links part of the scan, then raises."""

    tool = "raising"
    files = "the raising files"

    def __init__(self):
        self.marked = []

    def link(self, graph, scan):
        graph.add_node(Node(id="raising:half", kind=NodeKind.TASK, name="half", tool="raising"))
        raise KeyError("half")

    def mark_not_analysed(self, graph, reason):
        graph.nodes.pop("raising:half", None)
        self.marked.append(reason)


class RecordingReader(FakeReader):
    tool = "recording"

    def __init__(self):
        self.linked = []

    def link(self, graph, scan):
        self.linked.append(graph)


class TestLinking:
    """LP-os6: a linker runs in the server, so one that raises costs its own reader only, never
    the graph, which every other reader and dbt's own lineage share."""

    def server(self, project, tmp_path, *readers):
        server = LineagePilotServer()
        server.project = project
        server.index = SimpleNamespace(columns=None, indexing=False)
        for reader in readers:
            runner = ReaderRunner(reader, project, tmp_path, [], tmp_path / reader.tool, print)
            runner.stage, runner.scan = ReaderStage.DONE, {"files": []}
            server.readers[reader.tool] = runner
        return server

    async def test_a_link_that_raises_fails_only_its_own_reader(self, project, tmp_path):
        broken, working = RaisingReader(), RecordingReader()
        server = self.server(project, tmp_path, broken, working)
        graph = MetadataGraph()
        graph.add_node(Node(id="model.shop.orders", kind=NodeKind.MODEL, name="orders"))
        server.link_readers(graph)
        failed = server.readers["raising"]
        assert failed.stage is ReaderStage.FAILED
        assert failed.message == "linking them failed: KeyError"
        assert failed.scan is None
        assert broken.marked == ["the raising files could not be linked: KeyError"]
        assert "raising:half" not in graph.nodes and "model.shop.orders" in graph.nodes
        assert working.linked == [graph]
        assert server.readers["recording"].stage is ReaderStage.DONE

    async def test_a_moved_target_path_moves_every_readers_manifest(self, project, tmp_path):
        """LP-m2b: each reader is sent its project's manifest, and dbt_project.yml can move it."""
        server = self.server(project, tmp_path, READERS["airflow"], READERS["looker"])
        server.index = SimpleNamespace(project=project, request=lambda: None)
        server.spawn = lambda coroutine: coroutine.close()
        (project.root / "dbt_project.yml").write_text("name: shop\ntarget-path: build\n")
        server.reload_project()
        for runner in server.readers.values():
            sent = runner.request_body(tmp_path / "scan.json")["manifest"]
            assert sent == str(project.root / "build" / "manifest.json")

    def test_codelens_is_told_which_readers_have_not_read(self, project, tmp_path):
        """LP-vd1: by tool name, sorted; a reader that has read is not named."""
        server = self.server(
            project, tmp_path, READERS["looker"], READERS["powerbi"], READERS["airflow"]
        )
        server.readers["powerbi"].stage = ReaderStage.SCANNING
        server.readers["looker"].stage = ReaderStage.PENDING
        assert server.unread_readers() == (["Looker", "Power BI"], [])
        server.readers["looker"].stage = ReaderStage.FAILED
        assert server.unread_readers() == (["Power BI"], ["Looker"])


class TestWorker:
    def run(self, request):
        out = io.StringIO()
        code = worker.main(request, out)
        return code, [json.loads(line) for line in out.getvalue().splitlines()]

    def test_the_worker_runs_the_reader_named_by_its_tool(self, fake, tmp_path):
        (tmp_path / "pipelines" / "a").mkdir(parents=True)
        (tmp_path / "pipelines" / "a" / "x.fake").write_text("")
        output = tmp_path / "out" / "scan.json"
        request = {
            "task": "read",
            "tool": "fake",
            "projectDir": str(tmp_path),
            "workspace": str(tmp_path),
            "paths": ["pipelines"],
            "manifest": "target/manifest.json",
            "output": str(output),
        }
        code, events = self.run(request)
        assert code == 0
        assert events == [{"event": "read", "tool": "fake", "path": str(output)}]
        assert json.loads(output.read_text()) == {
            "files": ["pipelines/a/x.fake"],
            "manifest": "target/manifest.json",
        }

    def test_a_reader_that_takes_settings_is_given_them(self, fake, tmp_path):
        fake.settings = ("fakeMode",)
        fake.read = lambda root, space, paths, manifest, settings=None: {"settings": settings}
        output = tmp_path / "scan.json"
        request = {
            "task": "read",
            "tool": "fake",
            "projectDir": str(tmp_path),
            "workspace": str(tmp_path),
            "paths": [],
            "output": str(output),
            "settings": {"fakeMode": "fast"},
        }
        assert self.run(request)[0] == 0
        assert json.loads(output.read_text()) == {"settings": {"fakeMode": "fast"}}

    def test_one_that_takes_none_is_not(self, fake, tmp_path):
        output = tmp_path / "scan.json"
        request = {
            "task": "read",
            "tool": "fake",
            "projectDir": str(tmp_path),
            "workspace": str(tmp_path),
            "paths": [],
            "output": str(output),
            "settings": {"fakeMode": "fast"},
        }
        assert self.run(request)[0] == 0
        assert json.loads(output.read_text()) == {"files": [], "manifest": None}

    def test_the_looker_dialect_reaches_the_scan(self, tmp_path):
        (tmp_path / "v.view.lkml").write_text("view: v {\n  sql_table_name: `p.d.t` ;;\n}\n")
        output = tmp_path / "scan.json"
        request = {
            "task": "read",
            "tool": "looker",
            "projectDir": str(tmp_path),
            "workspace": str(tmp_path),
            "paths": ["."],
            "output": str(output),
            "settings": {"lookerSqlDialect": "bigquery"},
        }
        assert self.run(request)[0] == 0
        scan = json.loads(output.read_text())
        assert scan["dialect"] == "bigquery"
        assert scan["views"][0]["table"]["reads"][0]["parts"] == ["p", "d", "t"]

    def test_a_tool_with_no_reader_fails_with_words(self, tmp_path):
        code, events = self.run({"task": "read", "tool": "nope", "output": str(tmp_path / "x")})
        assert code == 1 and events[0]["event"] == "failed" and "KeyError" in events[0]["message"]
