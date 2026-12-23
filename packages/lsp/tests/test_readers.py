"""The server runs any reader the same way (task 7.3): the watch, the options and the worker.

A second reader is registered for each test, beside Airflow, so nothing here depends on what
Airflow's reader does.
"""

from __future__ import annotations

import asyncio
import gc
import json
import logging
import re
import shutil
import time
import weakref
from pathlib import Path
from types import SimpleNamespace

import pytest
from lineagepilot_core import limits
from lineagepilot_core.children import ChildExit, memory_limit_of
from lineagepilot_core.graph.model import MetadataGraph, Node, NodeKind
from lineagepilot_core.readers import child as child_module
from lineagepilot_core.readers.common.scan_file import Records, ScanFile, write_scan
from lineagepilot_core.readers.common.stamp import Stamps
from lineagepilot_core.readers.registry import READERS
from lsprotocol.types import WatchKind

from lineagepilot_lsp import methods
from lineagepilot_lsp import readers as readers_module
from lineagepilot_lsp import server as server_module
from lineagepilot_lsp.context import GraphContext
from lineagepilot_lsp.indexing import ColumnStage
from lineagepilot_lsp.project import read_project
from lineagepilot_lsp.readers import ReaderRunner, ReaderStage
from lineagepilot_lsp.server import LineagePilotServer, Options
from lineagepilot_lsp.watch import (
    ALL_READERS,
    MAX_WATCHED_FOLDERS,
    Change,
    classify,
    folder_watchers,
    folders_of,
    watchers,
)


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

    def files_read(self, scan):
        return list(scan.get("files", []))

    def read(self, project_root, workspace, paths, manifest):
        found = sorted(
            p.relative_to(workspace).as_posix()
            for folder in paths
            for p in (Path(workspace) / folder).rglob("*.fake")
        )
        return {"files": found, "manifest": manifest}

    def link(self, graph, scan):
        return None

    def link_in_steps(self, graph, scan, reading=None):
        self.link(graph, scan)
        yield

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

        assert change("pipelines/a/x.fake") == (Change.READERS, ["fake"])
        assert change("dags/d.py") == (Change.READERS, ["airflow"])
        assert change("pipelines/x.py") is None
        assert change("dbt/.lineagepilot/lineage.yml") == (Change.READERS, [ALL_READERS])

    def test_every_projects_files_that_the_readers_read_are_watched(self, fake, project, tmp_path):
        """LP-qd5l: each project's selectors.yml, and each dbt_project.yml in the workspace."""
        found = {
            (w.glob_pattern.base_uri, w.glob_pattern.pattern)
            for w in watchers(project, tmp_path, PATHS)
        }
        assert (project.root.as_uri(), "selectors.yml") in found
        assert (tmp_path.as_uri(), "**/{dbt_project.yml,selectors.yml}") in found

    def test_a_projects_selectors_are_read_again_by_every_reader(self, fake, project, tmp_path):
        """LP-qd5l: the readers run a YAML selector by selectors.yml (LP-pwr6), and read a project's
        flags: in its dbt_project.yml, in any project of the workspace."""
        every = (Change.READERS, ["airflow", "fake"])
        for folder in ("other", "dbt_packages/pkg", "nested/target/x", ".hidden"):
            (tmp_path / folder).mkdir(parents=True)
            (tmp_path / folder / "dbt_project.yml").write_text("name: other\n")
        (tmp_path / "loose").mkdir()

        def change(path, paths=PATHS):
            return classify(project, tmp_path, paths, tmp_path / path)

        assert change("dbt/selectors.yml") == every
        assert change("other/selectors.yml") == every
        assert change("other/dbt_project.yml") == every
        assert change("gone/dbt_project.yml") == every  # a project deleted
        assert change("dbt/dbt_project.yml") == (Change.PROJECT, ["dbt_project.yml"])
        assert change("loose/selectors.yml") is None  # no project beside it
        for folder in ("dbt_packages/pkg", "nested/target/x", ".hidden"):
            assert change(f"{folder}/selectors.yml") is None
            assert change(f"{folder}/dbt_project.yml") is None
        assert change("dbt/selectors.yml", {}) is None  # no reader to read it
        assert classify(project, None, PATHS, project.root / "selectors.yml") == every

    def test_a_file_two_readers_own_is_read_again_by_those_two(self, fake, project, tmp_path):
        """LP-3wq: Dagster's default, the whole workspace, owns every DAG file too."""
        paths = {"airflow": ["shared"], "dagster": ["."], "fake": ["shared"], "looker": ["."]}
        fake.owns = lambda relative, paths: relative.startswith("shared/")
        assert classify(project, tmp_path, paths, tmp_path / "shared" / "d.py") == (
            Change.READERS,
            ["airflow", "dagster", "fake"],
        )

    def test_a_folder_created_or_deleted_is_read_again_by_the_readers_that_read_in_it(
        self, fake, project, tmp_path
    ):
        """LP-3wq: the editor reports a deleted or renamed folder as one event, for the folder."""
        folders = {"airflow": folders_of(["dags/team/d.py"]), "fake": folders_of(["x/y.fake"])}

        def change(path, read=folders):
            return classify(project, tmp_path, PATHS, tmp_path / path, read)

        assert change("dags/team") == (Change.READERS, ["airflow"])
        assert change("dags") == (Change.READERS, ["airflow"])
        assert change("x") == (Change.READERS, ["fake"])
        assert change("dags/other") is None  # it read nothing there
        assert change("dags/team", None) is None  # a folder's own change is not its files'
        assert change("pipelines/a/x.fake", None) == (Change.READERS, ["fake"])

    def test_the_folders_of_the_files_read_and_those_above_them(self):
        assert folders_of(["a/b/c.py", "a/d.py", "e/f.py", "g.py"]) == {"a", "a/b", "e"}
        assert folders_of([]) == frozenset()

    def test_the_folders_read_are_watched_for_creation_and_deletion(self, tmp_path):
        [watcher] = folder_watchers(tmp_path, {"b/c", "a", "b", "odd{name", "x/*"})
        assert watcher.glob_pattern.base_uri == tmp_path.as_uri()
        # What is created or deleted at the root, and in each folder; no escape in the globs
        assert watcher.glob_pattern.pattern == "{*,a/*,b/*,b/c/*}"
        assert watcher.kind == WatchKind.Create | WatchKind.Delete
        assert folder_watchers(tmp_path, []) == []

    def test_the_shallowest_folders_are_watched_if_there_are_too_many(self, tmp_path):
        deep = {f"a/{n}" for n in range(MAX_WATCHED_FOLDERS)}
        [watcher] = folder_watchers(tmp_path, deep | {"a"})
        watched = watcher.glob_pattern.pattern.strip("{}").split(",")[1:]
        assert len(watched) == MAX_WATCHED_FOLDERS and watched[0] == "a/*"

    def test_a_new_folder_is_read_by_the_readers_whose_folders_it_is_in(
        self, fake, project, tmp_path
    ):
        """LP-3wq: on Linux the editor may report a new folder, and miss the files written into
        it at once, as a checkout writes them."""
        folders = {"airflow": folders_of(["dags/d.py"]), "fake": folders_of(["pipelines/a.fake"])}
        for folder in ("dags/new", "dags/__pycache__", "dags/new/deeper", "pipelines", "other"):
            (tmp_path / folder).mkdir(parents=True, exist_ok=True)
        (tmp_path / "dags" / "notes.txt").write_text("")

        def created(path):
            return classify(project, tmp_path, PATHS, tmp_path / path, folders, created=True)

        assert created("dags/new") == (Change.READERS, ["airflow"])
        assert created("pipelines") == (Change.READERS, ["fake"])  # at the root
        assert created("dags/__pycache__") is None  # never read
        assert created("dags/notes.txt") is None  # a file is its owners'
        assert created("dags/new/deeper") is None  # not in a folder read: its own is reported
        assert created("other") is None  # no reader's folder
        assert classify(project, tmp_path, PATHS, tmp_path / "dags/new", folders) is None

    def test_a_bundles_deployment_state_is_never_read(self, fake, project, tmp_path):
        """LP-96p: the Databricks CLI's first command in a bundle creates ``.databricks`` at its
        root, which a reader of the whole workspace would otherwise read again."""
        paths = {**PATHS, "dagster": ["."]}
        for folder in (".databricks", "new"):
            (tmp_path / folder).mkdir()

        def created(path):
            return classify(project, tmp_path, paths, tmp_path / path, {}, created=True)

        assert created("new") == (Change.READERS, ["dagster"])
        assert created(".databricks") is None


class TestOptions:
    def test_every_reader_gets_its_defaults(self, fake):
        options = Options.from_json({})
        assert options.reader_paths == {
            "airflow": ["**/dags"],
            "dagster": ["."],
            "databricks": ["."],
            "dlt": ["."],
            "fake": ["pipelines"],
            "github_actions": ["."],
            "lightdash": ["."],
            "looker": ["."],
            "meltano": ["."],
            "openlineage": ["."],
            "powerbi": ["."],
        }

    def test_each_reader_has_its_own_option(self, fake):
        options = Options.from_json(
            {
                "dagFolders": ["orchestration"],
                "dagsterPaths": ["defs"],
                "databricksPaths": ["bundles"],
                "dltPaths": ["load"],
                "fakePaths": ["x", 3],
                "githubActionsPaths": ["ci/.github/workflows"],
                "lookerPaths": ["bi"],
                "lightdashPaths": ["lightdash"],
                "meltanoPaths": ["meltano"],
                "openlineagePaths": ["events"],
                "powerbiPaths": ["pbi"],
            }
        )
        assert options.reader_paths == {
            "airflow": ["orchestration"],
            "dagster": ["defs"],
            "databricks": ["bundles"],
            "dlt": ["load"],
            "fake": ["x"],
            "github_actions": ["ci/.github/workflows"],  # as written: the reader cleans it
            "lightdash": ["lightdash"],
            "looker": ["bi"],
            "meltano": ["meltano"],
            "openlineage": ["events"],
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
    def test_a_name_begins_a_sentence_as_it_is_written(self):
        assert readers_module.sentence("the DAG files") == "The DAG files"
        assert readers_module.sentence("") == ""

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

    def test_it_sends_the_users_artifact_size(self, project, tmp_path):
        """LP-aua: the child's memory limit comes from the user's setting, as the indexer's
        does, not from the core's default."""
        runner = ReaderRunner(
            READERS["looker"],
            project,
            tmp_path,
            ["."],
            tmp_path / "out",
            lambda: None,
            max_artifact_bytes=64 * 2**20,
        )
        body = runner.request_body(tmp_path / "scan.json")
        assert body["maxArtifactBytes"] == 64 * 2**20
        command = child_module.command("python", body)
        assert memory_limit_of(command) == limits.memory_limit(64 * 2**20)

    def test_the_server_gives_every_reader_the_users_size_and_one_set_of_turns(
        self, project, tmp_path
    ):
        server = LineagePilotServer()
        server.project = project
        server.options = Options.from_json({"maxArtifactMB": 64, "storagePath": str(tmp_path)})
        runners = [server._runner(tool, ["."]) for tool in ("looker", "powerbi")]
        assert [r.max_artifact_bytes for r in runners] == [64 * 2**20] * 2
        assert all(r.turns is server.reader_turns for r in runners)


class TestTurns:
    """LP-aua: the readers' child processes take turns, a few at a time, beside the indexer's.
    A reader waiting for its turn is still reading."""

    @pytest.fixture
    def children(self, monkeypatch):
        """Stands in for the readers' child processes: each runs until the test opens its gate,
        then says it read."""
        children = SimpleNamespace(started=[], running=set(), most=0, gates={})

        def gate(name):
            return children.gates.setdefault(name, asyncio.Event())

        children.gate = gate

        async def run_worker(command, on_event):
            body = json.loads(command[-1])  # the request, as worker.command puts it
            name = Path(body["output"]).parent.name  # the runner's directory
            children.started.append(name)
            children.running.add(name)
            children.most = max(children.most, len(children.running))
            try:
                await gate(name).wait()
            finally:
                children.running.discard(name)
            write_scan({"files": []}, Path(body["output"]))
            await on_event({"event": "read"})
            return ChildExit(0)

        monkeypatch.setattr(readers_module.indexing, "run_worker", run_worker)
        return children

    @pytest.fixture
    def make(self, fake, project, tmp_path):
        def make(names, turns):
            made = {}
            for name in names:
                made[name] = ReaderRunner(
                    fake,
                    project,
                    tmp_path,
                    ["pipelines"],
                    tmp_path / name,
                    lambda: None,
                    turns=turns,
                )
                made[name].directory.mkdir()
            return made

        return make

    async def test_no_more_run_at_once_than_there_are_turns(self, make, children):
        turns = asyncio.Semaphore(2)
        runners = make("abcd", turns)
        for runner in runners.values():
            runner.start("m")
        await until(lambda: len(children.running) == 2)
        await asyncio.sleep(0.05)  # time for the others to start, which they must not
        assert children.started == ["a", "b"]
        assert all(r.stage is ReaderStage.SCANNING for r in runners.values())
        children.gate("a").set()
        await until(lambda: "c" in children.started)
        assert children.running == {"b", "c"}
        for name in "bcd":
            children.gate(name).set()
        for runner in runners.values():
            await runner.wait()
        assert children.most == 2 and children.started == ["a", "b", "c", "d"]
        assert all(r.current_for("m") for r in runners.values())
        assert not turns.locked()

    async def test_a_reader_started_again_as_it_waits_reads_once(self, make, children):
        turns = asyncio.Semaphore(1)
        runners = make("ab", turns)
        runners["a"].start("m")
        runners["b"].start("m")
        await until(lambda: children.running == {"a"})
        runners["b"].start("n")  # its files changed: the scan waiting is cancelled
        children.gate("a").set()
        children.gate("b").set()
        for runner in runners.values():
            await runner.wait()
        assert children.started == ["a", "b"]
        assert runners["b"].current_for("n") and runners["b"].scan.name == "scan-2.json"
        assert not turns.locked()

    async def test_a_reader_stopped_as_it_waits_never_reads(self, make, children):
        turns = asyncio.Semaphore(1)
        runners = make("abc", turns)
        runners["a"].start("m")
        runners["b"].start("m")
        await until(lambda: children.running == {"a"})
        await runners["b"].stop()
        children.gate("a").set()
        children.gate("c").set()
        await runners["a"].wait()
        runners["c"].start("m")
        await runners["c"].wait()
        assert children.started == ["a", "c"]
        assert runners["c"].current_for("m") and not turns.locked()

    async def test_a_read_that_takes_too_long_gives_up_its_turn(self, make, children, monkeypatch):
        monkeypatch.setattr(child_module, "SCAN_TIMEOUT_S", 0.05)
        turns = asyncio.Semaphore(1)
        runners = make("ab", turns)
        children.gate("b").set()  # a's never opens
        runners["a"].start("m")
        runners["b"].start("m")
        await runners["a"].wait()
        await runners["b"].wait()
        assert runners["a"].stage is ReaderStage.FAILED and runners["b"].current_for("m")
        assert not turns.locked()

    async def test_waiting_for_a_turn_is_not_timed(self, make, children, monkeypatch):
        monkeypatch.setattr(child_module, "SCAN_TIMEOUT_S", 0.5)
        turns = asyncio.Semaphore(1)
        runner = make("a", turns)["a"]
        await turns.acquire()  # another reader's turn
        children.gate("a").set()
        runner.start("m")
        await asyncio.sleep(1.0)
        assert runner.stage is ReaderStage.SCANNING and children.started == []
        turns.release()
        await runner.wait()
        assert runner.current_for("m")

    async def test_each_read_says_how_long_it_waited_and_took(self, make, children, caplog):
        """LP-l21: the log says how long each read waited for a turn, took, or took to stop."""
        caplog.set_level(logging.INFO, logger=readers_module.__name__)
        turns = asyncio.Semaphore(1)
        runners = make("ab", turns)
        runners["a"].start("m")
        runners["b"].start("m")
        await until(lambda: children.running == {"a"})
        runners["a"].start("n")  # stopped as its child runs
        runners["b"].start("n")  # stopped as it waits
        await until(lambda: children.running == {"a"} and children.started == ["a", "a"])
        children.gate("a").set()
        children.gate("b").set()
        for runner in runners.values():
            await runner.wait()
        number = r"\d+\.\d\d"
        expected = [
            rf"The fake files: read 1 was stopped after {number} s, and {number} s waiting for "
            rf"a turn, and took {number} s to stop",
            rf"The fake files: read 1 was stopped as it waited for a turn, and took {number} s to "
            "stop",
            rf"The fake files: read 2 took {number} s, after {number} s waiting for a turn",
            rf"The fake files: read 2 took {number} s, after {number} s waiting for a turn",
        ]
        # The two stopped reads end in either order: Python 3.10 ends the waiting one first
        logged = sorted(r.getMessage() for r in caplog.records)
        assert len(logged) == len(expected), logged
        assert all(re.fullmatch(e, m) for e, m in zip(expected, logged, strict=True)), logged


class TestHeldScans:
    """LP-8as: a finished scan is held as the file its reader wrote, not decoded, and the file
    goes when nothing more needs it."""

    @pytest.fixture
    def child(self, monkeypatch):
        """Stands in for the reader's child process: it writes ``scan`` where it is told and
        says it read, or says what ``failure`` holds."""
        child = SimpleNamespace(scan={"files": ["a.fake"]}, failure=None, memory=None, hang=False)

        async def run_worker(command, on_event):
            body = json.loads(command[-1])  # the request, as worker.command puts it
            if child.hang:
                await asyncio.Event().wait()
            if child.memory is not None:  # the server's watch stopped it
                return ChildExit(-9, over_memory=child.memory)
            if child.failure is not None:
                await on_event({"event": "failed", "message": child.failure})
                return ChildExit(1)
            write_scan(child.scan, Path(body["output"]))
            await on_event({"event": "read"})
            return ChildExit(0)

        monkeypatch.setattr(readers_module.indexing, "run_worker", run_worker)
        return child

    @pytest.fixture
    def runner(self, fake, project, tmp_path, child):
        runner = ReaderRunner(
            fake, project, tmp_path, ["pipelines"], tmp_path / "out", lambda: None
        )
        runner.directory.mkdir()
        return runner

    def files(self, runner):
        return sorted(runner.directory.glob("*.json"))

    async def scan(self, runner, key):
        runner.start(key)
        await runner.wait()

    async def test_a_finished_scan_is_its_file(self, runner, child):
        await self.scan(runner, "a")
        assert runner.current_for("a") and self.files(runner) == [runner.scan]
        assert decoded(child_module.read_scan(runner.scan)) == child.scan

    async def test_a_new_scan_deletes_the_one_before(self, runner, child):
        await self.scan(runner, "a")
        first = runner.scan
        child.scan = {"files": ["b.fake"]}
        await self.scan(runner, "b")
        assert runner.scan != first and self.files(runner) == [runner.scan]
        assert decoded(child_module.read_scan(runner.scan)) == child.scan

    async def test_a_failed_scan_deletes_the_one_before(self, runner, child):
        await self.scan(runner, "a")
        child.failure = "no DAGs"
        await self.scan(runner, "b")
        assert runner.stage is ReaderStage.FAILED and runner.message == "no DAGs"
        assert runner.scan is None and self.files(runner) == []

    async def test_a_scan_too_large_is_a_failure_and_deleted(self, runner, monkeypatch):
        monkeypatch.setattr(child_module, "MAX_SCAN_BYTES", 4)
        await self.scan(runner, "a")
        assert runner.stage is ReaderStage.FAILED and "is over" in runner.message
        assert runner.scan is None and self.files(runner) == []

    async def test_a_child_stopped_for_memory_is_a_failure_that_says_so(self, runner, child):
        """LP-q9h."""
        child.memory = 2**30
        await self.scan(runner, "a")
        assert runner.stage is ReaderStage.FAILED
        assert runner.message == "the reader used more than 1.0 GB of memory and was stopped"
        assert runner.scan is None and self.files(runner) == []

    async def test_a_read_that_takes_too_long_is_a_failure_that_says_so(
        self, runner, child, monkeypatch
    ):
        monkeypatch.setattr(child_module, "SCAN_TIMEOUT_S", 0.05)
        child.hang = True
        await self.scan(runner, "a")
        assert runner.stage is ReaderStage.FAILED
        assert re.fullmatch(r"reading them took longer than \d+ s", runner.message or "")
        assert runner.scan is None and self.files(runner) == []

    async def test_a_scan_that_cannot_be_read_says_what_the_system_said(self, runner, monkeypatch):
        """LP-q9h: not only the error's type, and not where the scan is."""

        def denied(path):
            raise PermissionError(13, "Permission denied", str(path))

        monkeypatch.setattr(child_module, "_check_size", denied)
        await self.scan(runner, "a")
        assert runner.message == "the scan could not be read: Permission denied"
        assert runner.scan is None and self.files(runner) == []

    @pytest.mark.parametrize("let_go", ["release", "invalidate", "fail"])
    async def test_letting_it_go_deletes_its_file(self, runner, let_go):
        await self.scan(runner, "a")
        getattr(runner, let_go)(*(["linking failed"] if let_go == "fail" else []))
        assert runner.scan is None and not runner.current_for("a") and self.files(runner) == []

    async def test_stopping_deletes_its_file(self, runner):
        await self.scan(runner, "a")
        await runner.stop()
        assert runner.scan is None and self.files(runner) == []


class TestKeptScans:
    """LP-dbg: with a storage folder, a scan is kept between starts under a name made from what it
    was read from, and a reader starting takes it without a child while that is unchanged."""

    @pytest.fixture
    def child(self, monkeypatch):
        """Stands in for the reader's child process, and counts the reads it makes."""
        child = SimpleNamespace(scan={"files": ["a.fake"]}, reads=0, bodies=[])

        async def run_worker(command, on_event):
            body = json.loads(command[-1])
            child.reads += 1
            child.bodies.append(body)
            write_scan(child.scan, Path(body["output"]))
            await on_event({"event": "read"})
            return ChildExit(0)

        monkeypatch.setattr(readers_module.indexing, "run_worker", run_worker)
        return child

    @pytest.fixture
    def stamp(self):
        """The workspace's stamp, as the test sets it."""
        return SimpleNamespace(value="before")

    @staticmethod
    def stamps(value):
        return Stamps(value, {})

    @pytest.fixture
    def make(self, fake, project, tmp_path, stamp):
        """A runner as the server makes one at a start, for the same reader and folder."""

        async def stamped():
            return self.stamps(stamp.value)

        def make(settings=None, stamped=stamped):
            (tmp_path / "out").mkdir(exist_ok=True)  # as the child makes it
            return ReaderRunner(
                fake,
                project,
                tmp_path,
                ["pipelines"],
                tmp_path / "out",
                lambda: None,
                settings=settings,
                stamp=stamped,
                views=tmp_path / "views",
            )

        return make

    async def scan(self, runner, key="m1"):
        runner.start(key)
        await runner.wait()
        return runner

    def kept(self, tmp_path):
        return sorted((tmp_path / "out").glob(f"{readers_module.KEPT}*.json"))

    async def test_a_scan_read_is_kept_and_taken_at_the_next_start(self, make, child, tmp_path):
        first = await self.scan(make())
        kept = first.scan
        assert child.reads == 1 and self.kept(tmp_path) == [kept]
        first.release()  # linked: the server needs it no more
        await first.stop()  # and stops
        assert self.kept(tmp_path) == [kept]
        second = await self.scan(make())
        assert child.reads == 1, "no child for a scan kept"
        assert second.current_for("m1") and second.scan == kept
        assert decoded(child_module.read_scan(second.scan)) == child.scan
        await second.stop()
        assert self.kept(tmp_path) == [kept]

    async def test_the_children_share_a_folder_of_the_manifests_views(self, make, child, tmp_path):
        await self.scan(make())
        assert child.bodies[0]["manifestViews"] == str(tmp_path / "views")

    @pytest.mark.parametrize(
        "change",
        ["the workspace", "the manifest", "the settings"],
    )
    async def test_what_it_was_read_from_changing_reads_it_again(
        self, make, child, stamp, tmp_path, change
    ):
        await self.scan(make())
        settings, key = None, "m1"
        if change == "the workspace":
            stamp.value = "after"
        elif change == "the manifest":
            key = "m2"
        else:
            settings = {"fakeDialect": "duckdb"}
        child.scan = {"files": ["b.fake"]}
        again = await self.scan(make(settings), key)
        assert child.reads == 2 and again.current_for(key)
        assert self.kept(tmp_path) == [again.scan], "the one before is let go"
        assert decoded(child_module.read_scan(again.scan)) == child.scan

    async def test_another_readers_files_changing_keeps_this_ones(
        self, fake, project, tmp_path, child
    ):
        """Each reader's stamp is its own files and what no reader owns."""
        (tmp_path / "out").mkdir()
        own = {"fake": "1", "airflow": "1"}

        async def stamped():
            return Stamps("shared", dict(own))

        def make():
            return ReaderRunner(
                fake,
                project,
                tmp_path,
                ["pipelines"],
                tmp_path / "out",
                lambda: None,
                stamp=stamped,
            )

        await self.scan(make())
        own["airflow"] = "2"
        await self.scan(make())
        assert child.reads == 1
        own["fake"] = "2"
        await self.scan(make())
        assert child.reads == 2

    @pytest.mark.parametrize("let_go", ["invalidate", "fail"])
    async def test_changed_files_reindex_and_a_failed_link_keep_nothing(
        self, make, child, tmp_path, let_go
    ):
        """A reader's files changed, or **Reindex** (``invalidate``), or its scan could not be
        linked (``fail``): the next start reads, though the stamp is the same."""
        runner = await self.scan(make())
        getattr(runner, let_go)(*(["linking failed"] if let_go == "fail" else []))
        assert self.kept(tmp_path) == [] and list((tmp_path / "out").iterdir()) == []
        await self.scan(make())
        assert child.reads == 2

    async def test_a_kept_scan_that_cannot_be_linked_is_read_again(self, make, child, tmp_path):
        """Once: a scan read afresh that cannot be linked fails, as any does."""
        await self.scan(make())
        taken = await self.scan(make())
        assert taken.taken and child.reads == 1
        taken.fail("linking failed")
        assert taken.stage is ReaderStage.SCANNING
        await taken.wait()
        assert child.reads == 2 and taken.current_for("m1") and not taken.taken
        assert self.kept(tmp_path) == [taken.scan]
        taken.fail("linking failed")
        assert taken.stage is ReaderStage.FAILED and self.kept(tmp_path) == []

    async def test_a_workspace_that_cannot_be_stamped_keeps_nothing(self, make, child, tmp_path):
        async def unstamped():
            return None

        runner = await self.scan(make(stamped=unstamped))
        assert runner.scan.name.startswith("scan-") and self.kept(tmp_path) == []
        runner.release()
        assert list((tmp_path / "out").iterdir()) == []

    async def test_a_scan_kept_is_said_in_the_log(self, make, child, caplog):
        await self.scan(make())
        caplog.set_level(logging.INFO, logger=readers_module.__name__)
        await self.scan(make())
        number = r"\d+\.\d\d"
        (message,) = [r.getMessage() for r in caplog.records]
        assert re.fullmatch(
            rf"The fake files: read 1 took the scan kept from an earlier read, in {number} s",
            message,
        )

    async def test_a_reader_started_again_as_it_stamps_takes_the_latest(
        self, make, child, stamp, tmp_path
    ):
        gate = asyncio.Event()

        async def slow():
            await gate.wait()
            return self.stamps(stamp.value)

        runner = make(stamped=slow)
        runner.start("m1")
        await asyncio.sleep(0)
        runner.start("m2")
        gate.set()
        await runner.wait()
        assert child.reads == 1 and runner.current_for("m2")


class TestServerKeepsScans:
    """LP-dbg: the server keeps scans only where it has somewhere to keep them, and stamps the
    workspace once for the readers that start together."""

    def test_only_with_a_storage_folder(self, project, tmp_path):
        server = LineagePilotServer()
        server.project = project
        server.options = Options.from_json({"storagePath": str(tmp_path)})
        kept = server._runner("looker", ["."])
        assert kept.stamp is not None and kept.views == server.cache_dir() / "manifests"
        server = LineagePilotServer()
        server.project = project
        server.options = Options.from_json({})
        try:
            alone = server._runner("looker", ["."])
            assert alone.stamp is None and alone.views == server.cache_dir() / "manifests"
        finally:
            shutil.rmtree(server._temp_storage, ignore_errors=True)

    async def test_readers_starting_together_share_one_stamp(
        self, fake, project, tmp_path, monkeypatch
    ):
        taken = []

        def workspace_stamps(workspace, owners, files, leave_out, own_only):
            taken.append((workspace, owners, list(files), list(leave_out), own_only))
            time.sleep(0.05)
            return Stamps("shared", {})

        monkeypatch.setattr(server_module, "workspace_stamps", workspace_stamps)
        server = LineagePilotServer()
        server.project = project
        server.options = Options.from_json({"storagePath": str(tmp_path / "storage")})
        server.workspace_root = tmp_path
        server.readers = {"fake": server._runner("fake", ["pipelines"])}
        found = await asyncio.gather(*(server.workspace_stamp() for _ in range(5)))
        assert found == [Stamps("shared", {})] * 5 and len(taken) == 1
        workspace, owners, files, leave_out, own_only = taken[0]
        assert workspace == tmp_path and leave_out == [tmp_path / "storage"]
        assert project.manifest_path in files
        assert project.root / ".lineagepilot" / "lineage.yml" in files
        # Each file's owners are the readers', and the project's models count only for them
        assert owners("pipelines/a.fake") == ["fake"] and owners("dbt/models/a.sql") == []
        assert "dbt/models" in own_only and "dbt/seeds" in own_only
        await server.workspace_stamp()
        assert len(taken) == 2, "a stamp taken is not taken for a later start"

    async def test_a_stamp_that_fails_keeps_nothing(self, project, tmp_path, monkeypatch, caplog):
        def broken(*args):
            raise RuntimeError("bug")

        monkeypatch.setattr(server_module, "workspace_stamps", broken)
        server = LineagePilotServer()
        server.project = project
        server.options = Options.from_json({"storagePath": str(tmp_path)})
        assert await server.workspace_stamp() is None
        assert "The workspace could not be stamped" in caplog.text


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


class ListingReader(FakeReader):
    """Links a node for each record of its scan's list, one record at a step."""

    tool = "listing"
    files = "the listing files"

    def __init__(self):
        self.marked = []

    def link_in_steps(self, graph, scan, reading=None):
        for record in scan["items"]:
            yield
            graph.add_node(Node(id=f"listing:{record['name']}", kind=NodeKind.TASK, name="x"))

    def mark_not_analysed(self, graph, reason):
        for node_id in [n for n in graph.nodes if n.startswith("listing:")]:
            graph.remove_node(node_id)
        self.marked.append(reason)


class SteppingReader(FakeReader):
    """Links a node of its scan at a step, and says what it is doing."""

    tool = "stepping"
    files = "the stepping files"

    def __init__(self):
        self.started, self.stopped, self.ended, self.marked = [], [], [], []

    def link_in_steps(self, graph, scan, reading=None):
        self.started.append(scan["name"])
        try:
            for n in range(scan["nodes"]):
                yield
                node = Node(id=f"stepping:{scan['name']}.{n}", kind=NodeKind.TASK, name=str(n))
                graph.add_node(node)
        except GeneratorExit:
            self.stopped.append(scan["name"])
            raise
        self.ended.append(scan["name"])

    def mark_not_analysed(self, graph, reason):
        self.marked.append(reason)


class Cycle:
    """An object that refers to itself, which only the collector frees."""

    def __init__(self):
        self.me = self


class CyclingReader(FakeReader):
    """Leaves a cycle at each step, among other objects, and notes whether the collector is on."""

    tool = "cycling"
    files = "the cycling files"

    def __init__(self):
        self.collector, self.cycles, self.left = [], [], None

    def link_in_steps(self, graph, scan, reading=None):
        for _ in range(scan["steps"]):
            yield
            time.sleep(0.0005)  # so the link takes many slices
            self.collector.append(gc.isenabled())
            self.cycles.append(weakref.ref(Cycle()))
            [[] for _ in range(50)]  # as many objects as the collector, if on, would go through
        self.left = sum(ref() is not None for ref in self.cycles)


@pytest.fixture
def collector():
    """The collector on as each test begins, and on again after it, whatever the test did."""
    gc.enable()
    yield
    gc.enable()


def hold(runner, scan: dict, name: str = "scan") -> Path:
    """Give ``runner`` a finished scan: its file, as its child process leaves it."""
    runner.directory.mkdir(parents=True, exist_ok=True)
    path = runner.directory / f"{name}.json"
    write_scan(scan, path)
    runner.stage, runner.scan = ReaderStage.DONE, path
    return path


def decoded(scan) -> dict:
    """A scan file's scan, its lists decoded."""
    return {k: list(v) if isinstance(v, Records) else v for k, v in scan.items()}


async def until(condition, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        await asyncio.sleep(0.001)


class TestLinking:
    """LP-os6: a linker runs in the server, so one that raises costs its own reader only, never
    the graph, which every other reader and dbt's own lineage share.

    LP-qji: a scan is linked a slice at a time, one reader after another, and the event loop
    answers requests between slices."""

    def server(self, project, tmp_path, *readers):
        server = LineagePilotServer()
        server.project = project
        server.index = SimpleNamespace(columns=None, indexing=False)
        server.refresh_code_lenses = lambda: None
        server.notify_index_updated = lambda: None
        for reader in readers:
            runner = ReaderRunner(reader, project, tmp_path, [], tmp_path / reader.tool, print)
            hold(runner, {"files": []})
            server.readers[reader.tool] = runner
        graph = MetadataGraph()
        graph.add_node(Node(id="model.shop.orders", kind=NodeKind.MODEL, name="orders"))
        server.context = GraphContext(graph, project)
        return server

    def stepping(self, server, name="first", nodes=2000):
        """The stepping reader's runner, with a scan of ``nodes`` nodes."""
        runner = server.readers["stepping"]
        hold(runner, {"name": name, "nodes": nodes}, name)
        return runner

    async def started(self, server, reader):
        """Until the stepping reader's link has taken a step or two."""
        await until(lambda: reader.started and len(server.context.graph.nodes) > 1)

    async def test_a_link_that_raises_fails_only_its_own_reader(self, project, tmp_path):
        broken, working = RaisingReader(), RecordingReader()
        server = self.server(project, tmp_path, broken, working)
        graph = server.context.graph
        server.link_readers()
        await server.links_done()
        failed = server.readers["raising"]
        assert failed.stage is ReaderStage.FAILED
        assert failed.message == "linking them failed: KeyError"
        assert failed.scan is None
        assert broken.marked == [
            "the raising files are still being read",
            "the raising files could not be linked: KeyError",
        ]
        assert "raising:half" not in graph.nodes and "model.shop.orders" in graph.nodes
        assert working.linked == [graph]
        assert server.readers["recording"].stage is ReaderStage.DONE

    async def test_a_scan_is_linked_a_slice_at_a_time(self, project, tmp_path):
        reader = SteppingReader()
        server = self.server(project, tmp_path, reader, RecordingReader())
        runner = self.stepping(server, nodes=200_000)
        server.link_readers()
        assert server.reader_stage("stepping") == "scanning"
        assert server.reader_stage("recording") == "scanning"  # queued behind it
        assert server.unread_readers() == (["recording", "stepping"], [])
        await self.started(server, reader)
        assert reader.started == ["first"]
        linked = sum(n.startswith("stepping:") for n in server.context.graph.nodes)
        assert 0 < linked < 200_000  # the loop ran between slices
        await server.links_done()
        assert sum(n.startswith("stepping:") for n in server.context.graph.nodes) == 200_000
        assert server.reader_stage("stepping") == "done" and server.unread_readers() == ([], [])
        assert runner.scan is None  # let go: no full graph is coming
        assert not (tmp_path / "stepping" / "first.json").exists()

    async def test_the_collector_waits_until_a_link_ends(self, project, tmp_path, collector):
        """LP-5lr: left on, the collector went through what the link had made so far again and
        again, each time in one step. A request's own pause, begun and ended as the link runs,
        leaves it paused. What the link made is frozen after it, as before."""
        reader = CyclingReader()
        server = self.server(project, tmp_path, reader)
        hold(server.readers["cycling"], {"steps": 400})
        server.link_readers()
        await until(lambda: len(reader.collector) > 20)
        with methods.collector_paused():  # a request, between two slices
            pass
        assert not gc.isenabled()
        await server.links_done()
        assert reader.collector == [False] * 400
        assert reader.left == 400  # none was collected as it linked
        assert gc.isenabled() and methods._pauses == 0
        assert gc.get_freeze_count() > 0

    async def test_a_stopped_link_lets_the_collector_go_on(self, project, tmp_path, collector):
        reader = CyclingReader()
        server = self.server(project, tmp_path, reader)
        hold(server.readers["cycling"], {"steps": 400})
        server.link_readers()
        await until(lambda: len(reader.collector) > 20)
        server.release_graph()
        await until(gc.isenabled)
        assert methods._pauses == 0 and len(reader.collector) < 400

    async def test_the_scan_is_kept_while_the_full_graph_is_to_come(self, project, tmp_path):
        server = self.server(project, tmp_path, SteppingReader())
        server.index.columns = ColumnStage.COMPUTING
        runner = self.stepping(server, nodes=3)
        server.link_readers()
        await server.links_done()
        assert decoded(ScanFile(runner.scan.read_bytes())) == {"name": "first", "nodes": 3}

    async def test_a_new_scan_links_again_from_the_start(self, project, tmp_path, collector):
        reader = SteppingReader()
        server = self.server(project, tmp_path, reader)
        self.stepping(server, "first", nodes=200_000)
        server.link_readers()
        await self.started(server, reader)
        runner = self.stepping(server, "second", nodes=3)
        server.reader_changed(runner)
        assert reader.stopped == ["first"]
        await server.links_done()
        assert reader.started == ["first", "second"]
        assert runner.scan is None and server.reader_stage("stepping") == "done"
        # The first link's pause ended as it was stopped, the second's as it ended
        assert gc.isenabled() and methods._pauses == 0

    async def test_a_reader_queued_keeps_its_place(self, project, tmp_path):
        reader, recording = SteppingReader(), RecordingReader()
        server = self.server(project, tmp_path, reader, recording)
        self.stepping(server, nodes=200_000)
        server.link_readers()
        server.reader_changed(server.readers["recording"])
        assert list(server._link_queue) == ["recording"]
        await server.links_done()
        assert recording.linked == [server.context.graph]

    async def test_a_replaced_graph_stops_the_links_and_keeps_the_scans(self, project, tmp_path):
        reader, recording = SteppingReader(), RecordingReader()
        server = self.server(project, tmp_path, reader, recording)
        runner = self.stepping(server, nodes=200_000)
        server.link_readers()
        await self.started(server, reader)
        server.release_graph()
        assert reader.stopped == ["first"] and server._link_run is None
        assert not server._link_queue and recording.linked == []
        assert runner.scan is not None and server.readers["recording"].scan is not None
        await asyncio.sleep(0)
        assert server._link_run is None

    async def test_a_failed_scan_stops_the_link_of_the_one_before(self, project, tmp_path):
        reader = SteppingReader()
        server = self.server(project, tmp_path, reader)
        runner = self.stepping(server, nodes=200_000)
        server.link_readers()
        await self.started(server, reader)
        runner.stage, runner.message = ReaderStage.FAILED, "it timed out"
        server.reader_changed(runner)
        assert reader.stopped == ["first"] and server._link_run is None
        assert reader.marked[-1] == "the stepping files could not be read: it timed out"
        assert server.reader_stage("stepping") == "failed"

    async def test_a_failed_read_fails_only_its_own_reader(self, project, tmp_path):
        """LP-q9h: reader_changed's failure, beside a reader that read."""
        stepping, recording = SteppingReader(), RecordingReader()
        server = self.server(project, tmp_path, stepping, recording)
        runner = self.stepping(server, nodes=3)
        server.link_readers()
        await server.links_done()
        why = "the reader used more than 1.0 GB of memory and was stopped"
        runner.stage, runner.message = ReaderStage.FAILED, why
        server.reader_changed(runner)
        await server.links_done()
        assert stepping.marked[-1] == f"the stepping files could not be read: {why}"
        assert server.reader_stage("stepping") == "failed"
        assert recording.linked == [server.context.graph]
        assert server.reader_stage("recording") == "done"

    async def test_a_scan_file_that_cannot_be_read_says_what_the_system_said(
        self, project, tmp_path
    ):
        """LP-q9h: not only the error's type, and not where the scan is."""
        server = self.server(project, tmp_path, SteppingReader())
        runner = server.readers["stepping"]
        path = hold(runner, {})
        path.unlink()
        with pytest.raises(OSError) as raised:
            child_module.read_scan(path)
        server.link_readers()
        await server.links_done()
        assert runner.stage is ReaderStage.FAILED
        assert runner.message == f"the scan could not be read: {raised.value.strerror}"
        assert str(tmp_path) not in runner.message

    async def test_a_scan_that_fails_with_a_bug_is_logged_whole(
        self, project, tmp_path, monkeypatch, caplog
    ):
        def broken(path):
            raise RuntimeError("a bug")

        monkeypatch.setattr(server_module, "read_scan", broken)
        server = self.server(project, tmp_path, SteppingReader())
        runner = server.readers["stepping"]
        hold(runner, {})
        with caplog.at_level(logging.WARNING, logger=server_module.__name__):
            server.link_readers()
            await server.links_done()
        assert runner.message == "the scan could not be read: RuntimeError"
        [record] = [r for r in caplog.records if "could not be read" in r.getMessage()]
        assert record.exc_info and str(record.exc_info[1]) == "a bug"

    async def test_a_reader_reading_again_is_not_linked_from_the_queue(self, project, tmp_path):
        reader, recording = SteppingReader(), RecordingReader()
        server = self.server(project, tmp_path, reader, recording)
        self.stepping(server, nodes=200_000)
        server.link_readers()
        server.readers["recording"].stage = ReaderStage.SCANNING  # its files changed
        await server.links_done()
        assert recording.linked == []

    async def test_a_link_overtaken_by_a_new_read_lets_the_new_one_be(self, project, tmp_path):
        reader = SteppingReader()
        server = self.server(project, tmp_path, reader)
        runner = self.stepping(server, nodes=200_000)
        server.link_readers()
        await self.started(server, reader)
        runner.stage, runner.manifest_key = ReaderStage.SCANNING, "next"  # its files changed
        await server.links_done()
        assert runner.scan is not None and runner.manifest_key == "next"

    async def test_a_scan_that_cannot_be_decoded_fails_its_reader(self, project, tmp_path):
        reader = SteppingReader()
        server = self.server(project, tmp_path, reader)
        runner = server.readers["stepping"]
        path = hold(runner, {})
        path.write_text("{not json\n")
        server.link_readers()
        await server.links_done()
        assert runner.stage is ReaderStage.FAILED
        assert runner.message == "the scan could not be read: its header is not JSON"
        assert reader.marked[-1] == (
            "the stepping files could not be read: the scan could not be read: "
            "its header is not JSON"
        )
        assert runner.scan is None and not path.exists()

    async def test_a_batch_that_cannot_be_decoded_fails_its_reader_as_it_is_linked(
        self, project, tmp_path, monkeypatch
    ):
        """LP-ey9: a list is decoded a batch at a time in the link's steps, so a bad batch is
        found there; what the link added before it is taken out."""
        monkeypatch.setattr("lineagepilot_core.readers.common.scan_file.BATCH_BYTES", 1)
        reader = ListingReader()
        server = self.server(project, tmp_path, reader)
        runner = server.readers["listing"]
        path = hold(runner, {"items": [{"name": "a"}, {"name": "b"}, {"name": "c"}]})
        lines = path.read_bytes().split(b"\n")
        assert len(lines) == 5  # the header, a batch for each record, and the end
        path.write_bytes(b"\n".join([*lines[:3], b"[{not json", *lines[4:]]))
        server.link_readers()
        await server.links_done()
        assert runner.stage is ReaderStage.FAILED
        assert runner.message == "the scan could not be read: a batch of 'items' is not JSON"
        assert reader.marked[-1] == (
            "the listing files could not be read: the scan could not be read: "
            "a batch of 'items' is not JSON"
        )
        assert not [n for n in server.context.graph.nodes if n.startswith("listing:")]
        assert runner.scan is None and not path.exists()

    async def test_one_scan_is_decoded_at_a_time(self, project, tmp_path, monkeypatch):
        """LP-8as: each when its link starts, and let go when it ends."""
        reader, recording = SteppingReader(), RecordingReader()
        server = self.server(project, tmp_path, reader, recording)
        self.stepping(server, nodes=20_000)
        decoded = []
        real = server_module.read_scan

        def read_scan(path):
            decoded.append((path.parent.name, list(reader.ended)))
            return real(path)

        monkeypatch.setattr(server_module, "read_scan", read_scan)
        server.link_readers()
        await server.links_done()
        assert decoded == [("stepping", []), ("recording", ["first"])]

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

    def test_a_changed_dbt_project_yml_is_read_again_by_every_reader(self, project, tmp_path):
        """LP-qd5l: the readers read its flags:, so its paths need not move for them to read."""
        server = self.server(project, tmp_path, READERS["airflow"], READERS["looker"])
        server.index = SimpleNamespace(project=project, request=lambda: None)
        server.spawn = lambda coroutine: coroutine.close()
        told = []
        server.readers_changed = told.append
        (project.root / "dbt_project.yml").write_text(
            "name: shop\nflags:\n  indirect_selection: cautious\n"
        )
        server.reload_project()
        assert told == [{"airflow", "looker"}]

    def test_a_moved_target_path_leaves_the_readers_to_the_new_graph(self, project, tmp_path):
        """LP-qd5l: the new graph's link starts each reader, so none starts on the old one, and no
        scan is kept for them to take."""
        server = self.server(project, tmp_path, READERS["airflow"], READERS["looker"])
        requested = []
        server.index = SimpleNamespace(project=project, request=lambda: requested.append(True))
        server.spawn = lambda coroutine: coroutine.close()
        told, dropped = [], []
        server.readers_changed = told.append
        for tool, runner in server.readers.items():
            runner.invalidate = lambda tool=tool: dropped.append(tool)
        (project.root / "dbt_project.yml").write_text("name: shop\ntarget-path: build\n")
        server.reload_project()
        assert (told, sorted(dropped), requested) == ([], ["airflow", "looker"], [True])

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
