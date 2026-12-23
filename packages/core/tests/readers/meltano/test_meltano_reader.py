"""The Meltano reader behind the reader contract (task 11.5): which files are its own, where it
finds projects, what a read says when it finds nothing, and the done-when: a project's files are
read, its plugins never run, and neither ``.env`` nor ``.meltano/`` is opened."""

from __future__ import annotations

import builtins
import importlib
import io
import os
import runpy
import socket
import subprocess
import sys

import pytest
from meltano_support import (
    DBT,
    EL,
    HOME,
    PROJECT,
    READER,
    job,
    linked,
    make_shop,
    pipelines,
    project,
    read,
    streams,
    tasks,
    write,
)

from lineagepilot_core.graph.model import MELTANO, MetadataGraph
from lineagepilot_core.readers.meltano import discovery
from lineagepilot_core.readers.registry import READERS

DAILY = job("tap-csv target-duckdb", "dbt-duckdb:build")


def _slashed(path: str) -> str:
    """A path with / between its parts, as the checks below write them, on Windows too."""
    return path.replace(os.sep, "/")


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


class TestContract:
    def test_it_is_registered(self):
        assert READERS[MELTANO] is not None and READERS[MELTANO].option == "meltanoPaths"
        assert READER.default_paths == (".",)

    @pytest.mark.parametrize(
        "relative, paths, owned",
        [
            ("meltano/meltano.yml", ["."], True),
            ("meltano/meltano.yml", ["meltano"], True),
            ("other/meltano.yml", ["meltano"], False),
            # The files include_paths may name, and a catalog
            ("meltano/config/jobs.yaml", ["meltano"], True),
            ("meltano/catalog.json", ["meltano"], True),
            # A lock file in plugins/, and no other
            ("meltano/plugins/loaders/target-duckdb--meltanolabs.lock", ["."], True),
            ("meltano/uv.lock", ["."], False),
            ("meltano/data/orders.csv", ["."], False),
            # Never .env, nor Meltano's own state
            ("meltano/.env", ["."], False),
            ("meltano/.meltano/run/tap-csv/tap.properties.json", ["."], False),
            ("meltano/.meltano/meltano.yml", ["."], False),
        ],
    )
    def test_which_files_are_its_own(self, relative, paths, owned):
        assert READER.owns(relative, paths) is owned

    def test_what_it_watches(self):
        assert READER.watch_globs(["."]) == [
            "**/*.yml",
            "**/*.yaml",
            "**/*.json",
            "**/plugins/*/*.lock",
        ]
        assert READER.watch_globs(["meltano", "x"]) == [
            "meltano/**/*.yml",
            "meltano/**/*.yaml",
            "meltano/**/*.json",
            "meltano/**/plugins/*/*.lock",
            "x/**/*.yml",
            "x/**/*.yaml",
            "x/**/*.json",
            "x/**/plugins/*/*.lock",
        ]

    def test_the_files_it_read(self, tmp_path):
        scan = read(make_shop(tmp_path / "shop", meltano=True))
        assert READER.files_read(scan) == [
            PROJECT,
            f"{HOME}/plugins/loaders/target-duckdb--meltanolabs.lock",
            f"{HOME}/plugins/utilities/dbt-duckdb--jwills.lock",
        ]
        assert all(READER.owns(f, ["."]) for f in READER.files_read(scan))

    def test_link_and_unlink(self, tmp_path):
        graph, _ = linked(make_shop(tmp_path / "shop", meltano=True))
        assert any(n.tool == MELTANO for n in graph.nodes.values())
        READER.unlink(graph)
        assert not any(n.tool == MELTANO for n in graph.nodes.values())
        assert MELTANO not in graph.readers

    def test_not_analysed_says_why(self):
        graph = MetadataGraph()
        READER.mark_not_analysed(graph, "the Meltano reader is off")
        assert READER.summary_json(graph)["reason"] == "the Meltano reader is off"
        assert READER.summary_json(None)["reason"] == "the Meltano projects were not read"

    def test_the_server_never_loads_the_reading_or_the_hub(self):
        """Only a reader's child process reads, so the registry, which the server imports, does not
        bring in the scan or the Hub's table (LP-1uhu)."""
        code = (
            "import sys, lineagepilot_core.readers.registry\n"
            "print(sorted(m for m in sys.modules\n"
            "             if m.startswith('lineagepilot_core.readers.meltano')))"
        )
        out = subprocess.run(
            [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True
        ).stdout
        assert "lineagepilot_core.readers.meltano.reader" in out
        for module in ("scan", "hub", "project", "streams", "naming"):
            assert f"lineagepilot_core.readers.meltano.{module}'" not in out


class TestNothingFound:
    def test_in_the_workspace(self, shop):
        graph, _ = linked(shop, {})
        summary = graph.readers[MELTANO]
        assert summary.analysed and summary.reason == "no Meltano projects found in the workspace"

    def test_in_folders_that_are_set(self, shop):
        write(shop, {PROJECT: project(jobs=(job("tap-csv target-duckdb"),))})
        scan = READER.read(shop, shop, ["elsewhere"], None)
        graph = MetadataGraph()
        READER.link(graph, scan)
        summary = graph.readers[MELTANO]
        assert not summary.analysed
        assert summary.reason == (
            "no Meltano projects were found in elsewhere; set lineagePilot.meltano.paths if they "
            "are elsewhere"
        )

    def test_a_project_with_nothing_to_run(self, shop):
        graph, _ = linked(shop, project(extractors=(), loaders=(), utilities=(DBT,)))
        summary = graph.readers[MELTANO]
        assert summary.analysed and summary.reason == (
            "no jobs, schedules or extractors found in the Meltano projects"
        )
        assert summary.files == 1


class TestDiscovery:
    def test_each_project_in_the_folders(self, shop):
        write(
            shop,
            {
                PROJECT: project(),
                "elt/b/meltano.yml": project(),
                "elt/a/meltano.yml": project(),
                # Never in a hidden folder, nor a file of another name
                ".hidden/meltano.yml": project(),
                "elt/c/meltano.yaml": project(),
            },
        )
        assert discovery.discover(str(shop), ["."]).projects == ["elt/a", "elt/b", HOME]
        assert discovery.discover(str(shop), ["elt"]).projects == ["elt/a", "elt/b"]
        scan = READER.read(shop, shop, ["."], None)
        assert [p["names"][0] for p in scan["pipelines"]] == ["elt/a", "elt/b", HOME]
        ids = {"/".join(p["names"]) for p in scan["pipelines"]}
        assert ids == {"elt/a/plugins", "elt/b/plugins", f"{HOME}/plugins"}

    def test_its_folder_is_escaped_in_ids(self, shop):
        write(shop, {"elt/a/meltano.yml": project(jobs=(job("tap-csv target-duckdb"),))})
        graph, _ = linked(shop)
        assert f"meltano:elt%2Fa/job/daily.{EL}" in graph.nodes

    def test_a_link_out_of_the_workspace_is_not_followed(self, shop, tmp_path):
        outside = tmp_path / "outside"
        write(outside, {"meltano.yml": project(jobs=(job("tap-csv target-duckdb"),))})
        (shop / "linked").symlink_to(outside, target_is_directory=True)
        (shop / "meltano").mkdir()
        (shop / "meltano" / "meltano.yml").symlink_to(outside / "meltano.yml")
        assert discovery.discover(str(shop), ["."]).projects == []

    def test_a_lock_file_that_links_out_is_not_read(self, shop, tmp_path):
        outside = tmp_path / "outside.lock"
        outside.write_text('{"namespace": "outside", "settings": []}', encoding="utf-8")
        write(shop, {PROJECT: project(jobs=(job("tap-csv target-duckdb"),))})
        folder = shop / HOME / "plugins" / "extractors"
        folder.mkdir(parents=True)
        (folder / "tap-csv--meltanolabs.lock").symlink_to(outside)
        scan = READER.read(shop, shop, ["."], shop / "target" / "manifest.json")
        assert list(scan["hashes"]) == [PROJECT]
        [unknown] = scan["unknowns"]
        assert unknown["reason"] == "the file was not read: outside"

    def test_too_many_projects(self, shop, monkeypatch):
        monkeypatch.setattr(discovery, "MAX_PROJECTS", 1)
        write(shop, {"a/meltano.yml": project(), "b/meltano.yml": project()})
        found = discovery.discover(str(shop), ["."])
        assert found.projects == ["a"]
        assert found.problems == ["more than 1 Meltano projects were found; the rest were not read"]


class TestNeverRun:
    """The task's done-when: what a project's files say is read, and nothing in it runs: no plugin
    is installed, invoked or imported, and neither ``.env`` nor ``.meltano/`` is opened."""

    def test_a_project_is_read_and_never_run(self, shop, tmp_path, monkeypatch):
        marker = tmp_path / "marker"
        monkeypatch.setenv("LP_SIDE_EFFECT_MARKER", str(marker))
        side_effect = (
            "import os\n"
            'open(os.environ["LP_SIDE_EFFECT_MARKER"], "w").write("run")\n'
            'raise SystemExit("must never run")\n'
        )
        tap = {
            "name": "tap-csv",
            "variant": "meltanolabs",
            # What Meltano would install and run
            "pip_url": "-e ./plugins/custom/tap-shop",
            "executable": "./run.sh",
            "select": ["raw_orders.*", "raw_customers.*"],
        }
        # A catalog in Meltano's own state is never read
        state = {"name": "tap-state", "variant": "x", "catalog": ".meltano/run/tap.properties.json"}
        utility = {**DBT, "commands": {"build": {"args": "build", "executable": "dbt_invoker"}}}
        text = project(
            extractors=(tap, state),
            utilities=(utility,),
            jobs=(DAILY,),
            # The patterns Meltano would match: never a hidden file or folder
            include_paths=[".env", ".meltano/*.yml", "*.yml"],
            env={"MELTANO_SECRET": "$(./run.sh)"},
        )
        files = {
            PROJECT: text,
            f"{HOME}/run.sh": "#!/bin/sh\n" + f"touch {marker}\n",
            f"{HOME}/plugins/custom/tap-shop/tap_shop/__init__.py": side_effect,
            f"{HOME}/plugins/custom/tap-shop/setup.py": side_effect,
            f"{HOME}/sitecustomize.py": side_effect,
            f"{HOME}/.env": "TARGET_DUCKDB_DEFAULT_TARGET_SCHEMA=from_env\n",
            f"{HOME}/.meltano/meltano.yml": "jobs: [{name: hidden, tasks: [tap-csv]}]\n",
            f"{HOME}/.meltano/run/tap.properties.json": '{"streams": []}',
        }
        write(shop, files)
        os.chmod(shop / HOME / "run.sh", 0o755)
        opened: list[str] = []
        imported: list[str] = []

        class Spy:
            def find_spec(self, name, path=None, target=None):
                imported.append(name)
                return None

        def forbidden(*a, **k):
            raise AssertionError("the reader must not run, import or connect to anything")

        real_open, real_os_open = builtins.open, os.open

        def spy_open(file, *a, **k):
            opened.append(_slashed(os.fspath(file) if not isinstance(file, int) else str(file)))
            return real_open(file, *a, **k)

        def spy_os_open(path, *a, **k):
            opened.append(_slashed(os.fspath(path)))
            return real_os_open(path, *a, **k)

        spy = Spy()
        sys.meta_path.insert(0, spy)
        monkeypatch.setattr(builtins, "open", spy_open)
        monkeypatch.setattr(io, "open", spy_open)
        monkeypatch.setattr(os, "open", spy_os_open)
        for name in ("Popen", "run", "call", "check_call", "check_output"):
            monkeypatch.setattr(subprocess, name, forbidden)
        for name in ("system", "popen", "execv", "execve", "spawnv", "fork", "posix_spawn"):
            if hasattr(os, name):
                monkeypatch.setattr(os, name, forbidden)
        monkeypatch.setattr(socket, "socket", forbidden)
        monkeypatch.setattr(socket, "create_connection", forbidden)
        monkeypatch.setattr(builtins, "exec", forbidden)
        monkeypatch.setattr(builtins, "eval", forbidden)
        monkeypatch.setattr(runpy, "run_path", forbidden)
        monkeypatch.setattr(importlib, "import_module", forbidden)
        try:
            scan = READER.read(shop, shop, ["."], shop / "target" / "manifest.json")
        finally:
            sys.meta_path.remove(spy)
            monkeypatch.undo()
        assert not marker.exists()
        assert not any(n.startswith(("tap_shop", "setup", "sitecustomize")) for n in imported)
        hidden = [p for p in opened if "/.env" in p or "/.meltano" in p]
        assert hidden == []
        # and it still read the project, past what it would run
        assert set(streams(scan)) == {"raw_orders", "raw_customers"}
        assert tasks(scan)["dbt-duckdb:build"]["runs"][0]["dbt_command"] == "build"
        assert set(pipelines(scan)) == {"job/daily", "plugins"}
        [pending] = tasks(scan, "plugins")["tap-state-to-target-duckdb"]["all_tables"]
        assert pending["why"].startswith("the extractor tap-state's catalog is not read")
        assert not any("/." in f for f in scan["hashes"])
        assert any(p.endswith(f"{HOME}/meltano.yml") for p in opened)
