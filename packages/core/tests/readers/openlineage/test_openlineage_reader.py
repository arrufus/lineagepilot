"""The OpenLineage reader behind the reader contract (task 11.6): which files are its own, where it
finds them (D-ah), what a read says when it finds nothing, and that a read only reads: nothing in
the workspace is run, imported or fetched."""

from __future__ import annotations

import builtins
import importlib
import os
import runpy
import socket
import subprocess
import sys

import pytest
from openlineage_support import (
    READER,
    lines,
    linked,
    make_shop,
    read,
    run_event,
    table,
    write,
)

from lineagepilot_core.graph.model import (
    OPENLINEAGE,
    PIPELINE_KINDS,
    MetadataGraph,
    Origin,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.openlineage import discovery
from lineagepilot_core.readers.registry import READERS

LOAD = run_event("load_orders", outputs=[table("impact_shop.main_raw.raw_orders")])
SHOP_FILES = [
    "exports/orders.openlineage.json",
    "openlineage/ingest.jsonl",
    "openlineage/spark.jsonl",
]


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


class TestContract:
    def test_it_is_registered(self):
        assert READERS[OPENLINEAGE] is not None
        assert READERS[OPENLINEAGE].option == "openlineagePaths"
        assert READER.default_paths == (".",)
        assert READER.kinds == PIPELINE_KINDS
        assert READER.origins == frozenset({Origin.OPENLINEAGE})
        assert READER.files == "the OpenLineage files"

    @pytest.mark.parametrize(
        "relative, paths, owned",
        [
            # Named as an OpenLineage file, anywhere, in any case
            ("events/run.openlineage.json", ["."], True),
            ("events/run.openlineage.jsonl", ["."], True),
            ("Events/RUN.OpenLineage.JSON", ["."], True),
            ("run.openlineage.json", ["."], True),
            # A JSON or JSON Lines file in a folder named openlineage, at any depth below it
            ("openlineage/events.jsonl", ["."], True),
            ("lake/OpenLineage/2026/12/events.json", ["."], True),
            # or whose own name, or a folder's, has openlineage in it (LP-bbm1)
            ("openlineage_events.jsonl", ["."], True),
            ("data/OpenLineageEvents.json", ["."], True),
            ("openlineage_events/events.jsonl", ["."], True),
            ("lake/dbt-openlineage/2026/run.json", ["."], True),
            ("openlineage.json", ["."], True),
            ("openlineage/notes.txt", ["."], False),
            ("openlineage_events.yml", ["."], False),
            ("lineage/events.json", ["."], False),
            ("events/run.json", ["."], False),
            # Never a hidden file or folder
            ("openlineage/.events.jsonl", ["."], False),
            (".openlineage/events.jsonl", ["."], False),
            (".hidden/run.openlineage.json", ["."], False),
            # Only in the folders that are set
            ("events/run.openlineage.json", ["events"], True),
            ("other/run.openlineage.json", ["events"], False),
            ("events/openlineage/run.json", ["events/openlineage"], True),
        ],
    )
    def test_which_files_are_its_own(self, relative, paths, owned):
        assert READER.owns(relative, paths) is owned

    def test_what_it_watches(self):
        assert READER.watch_globs(["."]) == [
            "**/*openlineage*.json",
            "**/*openlineage*.jsonl",
            "**/*openlineage*/**/*.json",
            "**/*openlineage*/**/*.jsonl",
        ]
        # A folder set whose own path has openlineage in it: every JSON file in it
        assert READER.watch_globs(["events/openlineage_events", "x"]) == [
            "events/openlineage_events/**/*openlineage*.json",
            "events/openlineage_events/**/*openlineage*.jsonl",
            "events/openlineage_events/**/*openlineage*/**/*.json",
            "events/openlineage_events/**/*openlineage*/**/*.jsonl",
            "events/openlineage_events/**/*.json",
            "events/openlineage_events/**/*.jsonl",
            "x/**/*openlineage*.json",
            "x/**/*openlineage*.jsonl",
            "x/**/*openlineage*/**/*.json",
            "x/**/*openlineage*/**/*.jsonl",
        ]

    def test_the_files_it_read(self, tmp_path):
        scan = read(make_shop(tmp_path / "shop", openlineage=True))
        assert READER.files_read(scan) == SHOP_FILES
        assert all(READER.owns(f, ["."]) for f in READER.files_read(scan))

    def test_link_and_unlink(self, tmp_path):
        root = make_shop(tmp_path / "shop", openlineage=True)
        graph, _ = linked(root)
        assert any(n.tool == OPENLINEAGE for n in graph.nodes.values())
        READER.unlink(graph)
        assert not any(n.tool == OPENLINEAGE for n in graph.nodes.values())
        assert OPENLINEAGE not in graph.readers
        assert graph.stats() == index_project(root).graph.stats()

    def test_not_analysed_says_why(self, tmp_path):
        graph, _ = linked(make_shop(tmp_path / "shop", openlineage=True))
        READER.mark_not_analysed(graph, "the OpenLineage reader is off")
        assert READER.summary_json(graph)["reason"] == "the OpenLineage reader is off"
        assert not any(n.tool == OPENLINEAGE for n in graph.nodes.values())
        assert READER.summary_json(None)["reason"] == "the OpenLineage files were not read"
        assert READER.summary_json(MetadataGraph())["reason"] == (
            "the OpenLineage files were not read"
        )

    def test_the_server_never_loads_the_reading(self):
        """Only a reader's child process reads, so the registry, which the server imports, does not
        bring in the scan or the decoding of events (LP-1uhu)."""
        code = (
            "import sys, lineagepilot_core.readers.registry\n"
            "print(sorted(m for m in sys.modules\n"
            "             if m.startswith('lineagepilot_core.readers.openlineage')))"
        )
        out = subprocess.run(
            [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True
        ).stdout
        assert "lineagepilot_core.readers.openlineage.reader'" in out
        for module in ("scan", "events"):
            assert f"lineagepilot_core.readers.openlineage.{module}'" not in out


class TestDiscovery:
    def test_the_files_in_the_folders(self, shop):
        write(
            shop,
            {
                "openlineage/b.jsonl": lines(LOAD),
                "openlineage/a.json": lines(LOAD),
                "lake/OpenLineage/2026/12/events.jsonl": lines(LOAD),
                "exports/Run.OpenLineage.json": lines(LOAD),
                # Not a candidate: another name, a hidden file, a folder tools keep their own in
                "exports/run.json": lines(LOAD),
                "openlineage/.b.jsonl": lines(LOAD),
                "target/openlineage/events.jsonl": lines(LOAD),
                "node_modules/x/openlineage/events.jsonl": lines(LOAD),
            },
        )
        found = discovery.discover(str(shop), ["."])
        assert [(c.path, c.named) for c in found.files] == [
            ("exports/Run.OpenLineage.json", True),
            ("lake/OpenLineage/2026/12/events.jsonl", False),
            ("openlineage/a.json", False),
            ("openlineage/b.jsonl", False),
        ]
        assert found.problems == []
        assert [c.path for c in discovery.discover(str(shop), ["exports"]).files] == [
            "exports/Run.OpenLineage.json"
        ]

    def test_a_file_or_a_pattern_may_be_set(self, shop):
        write(shop, {"openlineage/a.jsonl": lines(LOAD), "lake/x/openlineage/b.jsonl": lines(LOAD)})
        assert [c.path for c in discovery.discover(str(shop), ["openlineage/a.jsonl"]).files] == [
            "openlineage/a.jsonl"
        ]
        assert [c.path for c in discovery.discover(str(shop), ["lake/*"]).files] == [
            "lake/x/openlineage/b.jsonl"
        ]

    def test_a_folder_named_openlineage_that_is_set(self, shop):
        write(shop, {"events/openlineage/run.json": lines(LOAD)})
        scan = READER.read(shop, shop, ["events/openlineage"], None)
        assert list(scan["hashes"]) == ["events/openlineage/run.json"]
        assert scan["paths"] == ["events/openlineage"]

    def test_a_file_or_folder_whose_name_has_openlineage_in_it(self, shop):
        """LP-bbm1: files such as ``openlineage_events.jsonl``, and ``events.jsonl`` in a folder
        ``openlineage_events/``, are read as a folder named openlineage's are: a JSON file of
        another kind there is passed over in silence, since only ``*.openlineage.json`` names a
        file as one."""
        settings = {"transport": {"type": "http", "url": "http://127.0.0.1:5000"}}
        scan = read(
            shop,
            {
                "openlineage_events.jsonl": lines(LOAD),
                "data/openlineage_events/events.jsonl": lines(LOAD),
                "openlineage_settings.json": settings,
                "lineage/events.jsonl": lines(LOAD),
            },
            valid=False,
        )
        assert list(scan["hashes"]) == [
            "data/openlineage_events/events.jsonl",
            "openlineage_events.jsonl",
        ]
        assert scan["files"] == {"candidates": 3, "read": 2}
        assert scan["problems"] == []

    def test_a_json_file_that_holds_no_events_is_skipped_unless_it_is_named(self, shop):
        """In a folder named openlineage any JSON file is a candidate, as a client's settings may
        be: it is read only when its first event is OpenLineage's, and passed over in silence when
        it is not. A file named as one says why it was not read."""
        settings = {"transport": {"type": "http", "url": "http://127.0.0.1:5000"}}
        scan = read(
            shop,
            {
                "openlineage/settings.json": settings,
                "openlineage/events.jsonl": lines(LOAD),
                "exports/run.openlineage.json": settings,
            },
            valid=False,
        )
        assert list(scan["hashes"]) == ["exports/run.openlineage.json", "openlineage/events.jsonl"]
        assert scan["files"] == {"candidates": 3, "read": 1}
        assert scan["problems"] == [
            "exports/run.openlineage.json: not read: its first event has no OpenLineage schemaURL"
        ]


class TestNothingFound:
    def test_in_the_workspace(self, shop):
        graph, _ = linked(shop)
        summary = graph.readers[OPENLINEAGE]
        assert (summary.analysed, summary.files) == (True, 0)
        assert summary.reason == "no OpenLineage files found in the workspace"

    def test_in_folders_that_are_set(self, shop):
        write(shop, {"openlineage/events.jsonl": lines(LOAD)})
        graph = MetadataGraph()
        READER.link(graph, READER.read(shop, shop, ["elsewhere", "more"], None))
        summary = graph.readers[OPENLINEAGE]
        assert not summary.analysed
        assert summary.reason == (
            "no OpenLineage files were found in elsewhere, more; set "
            "lineagePilot.openlineage.paths if they are elsewhere"
        )

    def test_files_that_hold_no_jobs(self, shop):
        graph, _ = linked(shop, {"run.openlineage.json": []}, valid=False)
        summary = graph.readers[OPENLINEAGE]
        assert summary.analysed and summary.files == 1
        assert summary.reason == "no OpenLineage jobs found in the files read"
        assert summary.problems == ("run.openlineage.json: not read: it holds no events",)


class TestNeverRun:
    """A read only reads: nothing in the workspace is run, imported or fetched, neither the
    client's settings nor a URL in an event."""

    def test_the_files_are_read_and_nothing_runs(self, shop, tmp_path, monkeypatch):
        marker = tmp_path / "marker"
        monkeypatch.setenv("LP_SIDE_EFFECT_MARKER", str(marker))
        side_effect = (
            "import os\n"
            'open(os.environ["LP_SIDE_EFFECT_MARKER"], "w").write("run")\n'
            'raise SystemExit("must never run")\n'
        )
        event = run_event(
            "load_orders",
            outputs=[table("impact_shop.main_raw.raw_orders")],
            run_facets={
                # A facet the reader does not read, naming code and a URL
                "processing_engine": {
                    "_producer": "https://example.com/producer",
                    "_schemaURL": "http://127.0.0.1:9/ProcessingEngineRunFacet.json",
                    "name": "python",
                    "version": "__import__('os').system('touch marker')",
                }
            },
        )
        files = {
            "openlineage/events.jsonl": lines(event),
            # What OpenLineage's client would read, and code beside the events
            "openlineage.yml": "transport:\n  type: http\n  url: http://127.0.0.1:9\n",
            "openlineage/sitecustomize.py": side_effect,
            "openlineage/openlineage_sql.py": side_effect,
            "openlineage/run.sh": f"#!/bin/sh\ntouch {marker}\n",
        }
        write(shop, files, valid=False)
        os.chmod(shop / "openlineage" / "run.sh", 0o755)
        imported: list[str] = []

        class Spy:
            def find_spec(self, name, path=None, target=None):
                imported.append(name)
                return None

        def forbidden(*a, **k):
            raise AssertionError("the reader must not run, import or connect to anything")

        spy = Spy()
        sys.meta_path.insert(0, spy)
        for name in ("Popen", "run", "call", "check_call", "check_output"):
            monkeypatch.setattr(subprocess, name, forbidden)
        for name in ("system", "popen", "execv", "execve", "spawnv", "fork", "posix_spawn"):
            if hasattr(os, name):
                monkeypatch.setattr(os, name, forbidden)
        for name in ("socket", "create_connection", "getaddrinfo"):
            monkeypatch.setattr(socket, name, forbidden)
        monkeypatch.setattr(builtins, "exec", forbidden)
        monkeypatch.setattr(builtins, "eval", forbidden)
        monkeypatch.setattr(runpy, "run_path", forbidden)
        monkeypatch.setattr(importlib, "import_module", forbidden)
        try:
            scan = READER.read(shop, shop, ["."], None)
            graph = index_project(shop).graph
            READER.link(graph, scan)
        finally:
            sys.meta_path.remove(spy)
            monkeypatch.undo()
        assert not marker.exists()
        assert not any(n.startswith(("sitecustomize", "openlineage_sql")) for n in imported)
        assert list(scan["hashes"]) == ["openlineage/events.jsonl"]
        assert "openlineage:default/load_orders.load_orders" in graph.nodes
