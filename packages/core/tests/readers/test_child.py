"""A reader, run in a child process with the language server's limits, by the server and the CLI
alike (LP-id8)."""

from __future__ import annotations

import io
import json
import re
import sys
from pathlib import Path

import pytest
from support import copy_impact_shop

from lineagepilot_core.children import ChildExit
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers import child
from lineagepilot_core.readers.common.scan_file import ScanError, ScanFile, write_scan
from lineagepilot_core.readers.registry import READERS
from lineagepilot_core.snapshot import to_dict


class Fake:
    """A reader for files named *.fake, registered only in this process."""

    tool = "fake"
    option = "fakePaths"
    default_paths = ("pipelines",)
    files = "the fake files"
    settings: tuple[str, ...] = ()

    def read(self, project_root, workspace, paths, manifest):
        found = sorted(
            p.relative_to(workspace).as_posix()
            for folder in paths
            for p in (Path(workspace) / folder).rglob("*.fake")
        )
        return {"files": found, "manifest": manifest}


@pytest.fixture
def fake(monkeypatch):
    monkeypatch.setitem(READERS, "fake", Fake())
    return READERS["fake"]


class TestTheChild:
    """``main``, as the child runs it: here in this process, with a reader of its own."""

    def run(self, body):
        out = io.StringIO()
        code = child.main(body, out)
        return code, [json.loads(line) for line in out.getvalue().splitlines()]

    def body(self, tmp_path, **more):
        return {
            "tool": "fake",
            "projectDir": str(tmp_path),
            "workspace": str(tmp_path),
            "paths": [],
            "output": str(tmp_path / "out" / "scan.json"),
            **more,
        }

    def test_it_runs_the_reader_named_by_its_tool(self, fake, tmp_path):
        (tmp_path / "pipelines" / "a").mkdir(parents=True)
        (tmp_path / "pipelines" / "a" / "x.fake").write_text("")
        body = self.body(tmp_path, paths=["pipelines"], manifest="target/manifest.json")
        code, events = self.run(body)
        assert code == 0
        assert events == [{"event": "read", "tool": "fake", "path": body["output"]}]
        scan = ScanFile(Path(body["output"]).read_bytes())
        assert list(scan["files"]) == ["pipelines/a/x.fake"]
        assert scan["manifest"] == "target/manifest.json"

    def test_a_reader_that_takes_settings_is_given_them(self, fake, tmp_path, monkeypatch):
        monkeypatch.setattr(fake, "settings", ("fakeMode",), raising=False)
        monkeypatch.setattr(
            fake,
            "read",
            lambda root, space, paths, manifest, settings=None: {"settings": settings},
            raising=False,
        )
        body = self.body(tmp_path, settings={"fakeMode": "fast"})
        assert self.run(body)[0] == 0
        assert ScanFile(Path(body["output"]).read_bytes())["settings"] == {"fakeMode": "fast"}

    def test_one_that_takes_none_is_not(self, fake, tmp_path):
        body = self.body(tmp_path, settings={"fakeMode": "fast"})
        assert self.run(body)[0] == 0
        assert list(ScanFile(Path(body["output"]).read_bytes())["files"]) == []

    def test_the_looker_dialect_reaches_the_scan(self, tmp_path):
        (tmp_path / "v.view.lkml").write_text("view: v {\n  sql_table_name: `p.d.t` ;;\n}\n")
        body = self.body(
            tmp_path, tool="looker", paths=["."], settings={"lookerSqlDialect": "bigquery"}
        )
        assert self.run(body)[0] == 0
        scan = ScanFile(Path(body["output"]).read_bytes())
        assert scan["dialect"] == "bigquery"
        assert next(iter(scan["views"]))["table"]["reads"][0]["parts"] == ["p", "d", "t"]

    def test_a_tool_with_no_reader_fails_with_words(self, tmp_path):
        code, events = self.run({"tool": "nope", "output": str(tmp_path / "x")})
        assert code == 1 and events[0]["event"] == "failed" and "KeyError" in events[0]["message"]


@pytest.fixture(scope="module")
def shop(tmp_path_factory):
    root = tmp_path_factory.mktemp("shop") / "impact_shop"
    copy_impact_shop(root, dagster=True, bi=True)
    return root, root / "target" / "manifest.json"


class TestRead:
    """``read``, as the CLI runs it: in a real child."""

    @pytest.mark.parametrize("tool", sorted(READERS))
    def test_a_read_in_a_child_is_the_read_in_this_process(self, shop, tool):
        root, manifest = shop
        reader = READERS[tool]
        here = index_project(root).graph
        reader.link(here, reader.read(root, root, reader.default_paths, manifest))
        there = index_project(root).graph
        reader.link(there, child.read(reader, root, root, reader.default_paths, manifest))
        assert there.readers[tool].analysed and there.readers[tool] == here.readers[tool]
        assert to_dict(there) == to_dict(here)

    def test_one_past_its_time_says_so(self, shop, monkeypatch):
        root, manifest = shop
        monkeypatch.setattr(child, "SCAN_TIMEOUT_S", 0.01)
        with pytest.raises(child.ReadFailed) as failed:
            child.read(READERS["airflow"], root, root, ["dags"], manifest)
        assert re.fullmatch(r"reading them took longer than \d+ s", failed.value.problem)

    def test_one_that_cannot_start_says_so(self, shop, tmp_path):
        root, manifest = shop
        with pytest.raises(child.ReadFailed) as failed:
            child.read(
                READERS["airflow"], root, root, ["dags"], manifest, python=str(tmp_path / "x")
            )
        assert failed.value.problem.startswith("the reader could not start: ")

    def test_one_that_fails_in_its_child_says_why(self, shop, fake):
        """The child looks the tool up in its own registry, where there is no fake reader."""
        root, manifest = shop
        lines: list[str] = []
        with pytest.raises(child.ReadFailed) as failed:
            child.read(fake, root, root, [], manifest, on_stderr=lines.append)
        assert failed.value.problem == "KeyError: 'fake'"
        assert any("Traceback" in line for line in lines)


class TestWhyThereIsNoScan:
    def test_a_child_stopped_for_memory(self, tmp_path):
        ended = ChildExit(-9, over_memory=2**30)
        assert child.problem(ended, {}, tmp_path) == (
            "the reader used more than 1.0 GB of memory and was stopped"
        )

    def test_a_child_that_failed_or_stopped(self, tmp_path):
        assert child.problem(ChildExit(1), {"event": "failed", "message": "no DAGs"}, tmp_path) == (
            "no DAGs"
        )
        assert child.problem(ChildExit(3), {}, tmp_path) == "the reader stopped (3)"

    def test_a_scan_that_cannot_be_read_says_what_the_system_said(self, tmp_path):
        """Not only the error's type, and not where the scan is (LP-q9h)."""
        missing = tmp_path / "scan.json"
        with pytest.raises(OSError) as raised:
            missing.stat()
        found = {"event": "read"}
        assert child.problem(ChildExit(0), found, missing) == (
            f"the scan could not be read: {raised.value.strerror}"
        )
        missing.write_bytes(b"{}")
        assert child.problem(ChildExit(0), found, missing) is None

    def test_a_scan_over_the_cap(self, tmp_path, monkeypatch):
        path = tmp_path / "scan.json"
        write_scan({"links": ["x" * 100]}, path)
        monkeypatch.setattr(child, "MAX_SCAN_BYTES", 50)
        assert child.problem(ChildExit(0), {"event": "read"}, path) == (
            "the scan could not be read: it is over 0 MB"
        )
        with pytest.raises(child.ScanTooLarge):
            child.read_scan(path)
        monkeypatch.setattr(child, "MAX_SCAN_BYTES", 1000)
        assert list(child.read_scan(path)["links"]) == ["x" * 100]

    def test_what_is_said_of_each_error(self):
        assert child.unreadable(child.ScanTooLarge("it is over 128 MB")) == "it is over 128 MB"
        assert child.unreadable(ScanError("a batch is cut short")) == "a batch is cut short"
        error = PermissionError(13, "Permission denied", "/secret/scan.json")
        assert child.unreadable(error) == "Permission denied"
        assert child.unreadable(RuntimeError("a bug")) == "RuntimeError"


def test_the_request_carries_the_users_size_and_settings_only_when_given(tmp_path):
    looker = READERS["looker"]
    body = child.request(looker, tmp_path, tmp_path, ["."], None, tmp_path / "s", 64 * 2**20)
    assert body["maxArtifactBytes"] == 64 * 2**20 and "settings" not in body
    assert body["manifest"] is None and body["tool"] == "looker"
    body = child.request(
        looker, tmp_path, tmp_path, ["."], None, tmp_path / "s", settings={"lookerSqlDialect": "x"}
    )
    assert body["settings"] == {"lookerSqlDialect": "x"}
    cmd = child.command(sys.executable, body)
    assert cmd[3] == child.BOOTSTRAP and "lineagepilot_core.readers.child" in cmd[3]
