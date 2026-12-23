"""The dlt reader behind the reader contract (task 11.4): which files are its own, what a read
says when it finds nothing, its bounds, and the done-when: a pipeline's code is read and never
run."""

from __future__ import annotations

import builtins
import importlib
import runpy
import sys

import pytest
from dlt_support import (
    READER,
    RESOURCES,
    SCRIPT,
    SHOP,
    linked,
    make_shop,
    pipelines,
    read,
    resources,
    runs,
    write,
)

from lineagepilot_core.graph.model import DLT, MetadataGraph
from lineagepilot_core.readers.dlt import discovery
from lineagepilot_core.readers.registry import READERS


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


class TestContract:
    def test_it_is_registered(self):
        assert READERS[DLT] is not None and READERS[DLT].option == "dltPaths"
        assert READER.default_paths == (".",)

    @pytest.mark.parametrize(
        "relative, paths, owned",
        [
            ("load/shop.py", ["."], True),
            ("load/shop.py", ["load"], True),
            ("other/shop.py", ["load"], False),
            ("load/shop.txt", ["."], False),
            # A configuration is read by the scripts in its folder and below it (D-ad)
            ("load/.dlt/config.toml", ["load"], True),
            (".dlt/config.toml", ["load"], True),
            ("other/.dlt/config.toml", ["load"], False),
            ("load/sub/.dlt/config.toml", ["load"], True),
            # Never its secrets
            ("load/.dlt/secrets.toml", ["."], False),
        ],
    )
    def test_which_files_are_its_own(self, relative, paths, owned):
        assert READER.owns(relative, paths) is owned

    def test_what_it_watches(self):
        assert READER.watch_globs(["."]) == ["**/*.py", "**/.dlt/config.toml"]
        assert READER.watch_globs(["load", "x"]) == [
            "load/**/*.py",
            "x/**/*.py",
            "**/.dlt/config.toml",
        ]

    def test_the_files_it_read(self, shop):
        files = {SCRIPT: SHOP, "load/.dlt/config.toml": 'dataset_name = "x"\n'}
        scan = read(shop, files)
        assert READER.files_read(scan) == [SCRIPT, "load/.dlt/config.toml"]

    def test_link_and_unlink(self, shop):
        graph, scan = linked(shop, SHOP)
        assert any(n.tool == DLT for n in graph.nodes.values())
        READER.unlink(graph)
        assert not any(n.tool == DLT for n in graph.nodes.values()) and DLT not in graph.readers

    def test_not_analysed_says_why(self):
        graph = MetadataGraph()
        READER.mark_not_analysed(graph, "the dlt reader is off")
        assert READER.summary_json(graph)["reason"] == "the dlt reader is off"
        assert READER.summary_json(None)["reason"] == "the dlt pipelines were not read"


class TestNothingFound:
    def test_in_the_workspace(self, shop):
        graph, _ = linked(shop, {})
        summary = graph.readers[DLT]
        assert summary.analysed and summary.reason == "no dlt pipelines found in the workspace"

    def test_in_folders_that_are_set(self, shop):
        write(shop, {SCRIPT: SHOP})
        scan = READER.read(shop, shop, ["elsewhere"], None)
        graph = MetadataGraph()
        READER.link(graph, scan)
        summary = graph.readers[DLT]
        assert not summary.analysed
        assert summary.reason == (
            "no dlt pipelines were found in elsewhere; set lineagePilot.dlt.paths if they are "
            "elsewhere"
        )

    def test_a_file_that_mentions_dlt_but_does_not_import_it(self, shop):
        scan = read(shop, {"load/notes.py": "# dlt is great\nimport dlt_utils\n"})
        assert scan["files"]["python"] == []


class TestFiles:
    def test_a_file_that_cannot_be_parsed(self, shop):
        scan = read(shop, "import dlt\n\ndef broken(:\n")
        [unknown] = scan["unknowns"]
        assert (unknown["category"], unknown["file"]) == ("syntax_error", SCRIPT)
        assert unknown["reason"].startswith("the file imports dlt, and cannot be parsed")

    def test_a_file_over_the_cap(self, shop, monkeypatch):
        monkeypatch.setattr(discovery, "FILE_SIZE_CAP", 100)
        scan = read(shop, SHOP)
        [unknown] = [u for u in scan["unknowns"] if u["file"] == SCRIPT]
        assert unknown["category"] == "limit"
        assert unknown["reason"] == "the file is over 0 MB, so it was not checked for dlt pipelines"
        assert scan["pipelines"] == []

    def test_a_link_out_of_the_workspace_is_not_followed(self, shop, tmp_path):
        outside = tmp_path / "outside.py"
        outside.write_text(SHOP, encoding="utf-8")
        (shop / "load").mkdir()
        (shop / "load" / "linked.py").symlink_to(outside)
        assert read(shop)["files"]["python"] == []

    def test_a_module_that_runs_a_pipeline_is_read_once(self, shop):
        """Its run is its own, not that of each file that imports it."""
        second = """
            import dlt
            from first import pipeline


            @dlt.resource
            def raw_payments():
                yield []


            pipeline.run(raw_payments)
        """
        scan = read(shop, {"load/first.py": SHOP, "load/second.py": second})
        assert [(r["file"], len(r["resources"])) for r in runs(scan)] == [
            ("load/first.py", 2),
            ("load/second.py", 1),
        ]

    def test_a_file_that_uses_no_name_of_dlt_s_is_not_read(self, shop):
        """D-v: it is nobody's, even if it runs a pipeline that another file makes."""
        second = "import dlt\nfrom first import pipeline, orders\n\npipeline.run(orders)\n"
        scan = read(shop, {"load/first.py": SHOP, "load/second.py": second})
        assert [r["file"] for r in runs(scan)] == ["load/first.py"]


class TestBundles:
    """D-v: a file a Databricks bundle's pipeline names as a source is Databricks' code."""

    BUNDLE = {
        "databricks.yml": "bundle:\n  name: b\ninclude:\n  - resources/*.yml\n"
        "targets:\n  dev:\n    default: true\n",
        "resources/p.yml": "resources:\n  pipelines:\n    p:\n      catalog: c\n      schema: s\n"
        "      libraries:\n        - file: {path: ../load/shop.py}\n",
    }

    def test_a_bundle_s_source_is_not_read(self, shop):
        scan = read(shop, {**self.BUNDLE, SCRIPT: SHOP})
        assert scan["files"]["python"] == [] and scan["pipelines"] == []

    def test_any_other_file_is(self, shop):
        scan = read(shop, {**self.BUNDLE, SCRIPT: SHOP, "load/other.py": SHOP})
        assert scan["files"]["python"] == ["load/other.py"]
        assert set(resources(scan)) == {"raw_orders", "raw_customers"}


class TestNeverRun:
    """The task's done-when: what a pipeline's Python says is read, and it never runs."""

    def test_pipelines_are_never_imported_or_executed(self, shop, tmp_path, monkeypatch):
        marker = tmp_path / "marker"
        monkeypatch.setenv("LP_SIDE_EFFECT_MARKER", str(marker))
        side_effect = (
            "import os\n"
            'open(os.environ["LP_SIDE_EFFECT_MARKER"], "w").write("run")\n'
            'raise SystemExit("must never run")\n'
        )
        code = (
            side_effect
            + RESOURCES.replace("import dlt\n", "import dlt\nfrom sources_shop import rows\n")
            + """

@dlt.source
def shop():
    open(os.environ["LP_SIDE_EFFECT_MARKER"], "w").write("run")
    rows()
    return orders, raw_customers


if __name__ == "__main__":
    pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
    pipeline.run(shop())
    dlt.dbt.package(pipeline, "..").run_all()
"""
        )
        files = {
            SCRIPT: code,
            "load/sources_shop.py": side_effect + "def rows():\n    return []\n",
            "load/.dlt/config.toml": side_effect,  # not TOML: a problem, never run
        }
        imported: list[str] = []

        class Spy:
            def find_spec(self, name, path=None, target=None):
                imported.append(name)
                return None

        def forbidden(*a, **k):
            raise AssertionError("the reader must not exec/eval/run user code")

        write(shop, files)
        spy = Spy()
        sys.meta_path.insert(0, spy)
        monkeypatch.setattr(builtins, "exec", forbidden)
        monkeypatch.setattr(builtins, "eval", forbidden)
        monkeypatch.setattr(runpy, "run_path", forbidden)
        monkeypatch.setattr(importlib, "import_module", forbidden)
        try:
            scan = read(shop)
        finally:
            sys.meta_path.remove(spy)
            monkeypatch.undo()
        assert not marker.exists()
        assert not any(n.startswith(("sources_shop", "shop", "dlt", "os")) for n in imported)
        # and it still read the pipeline, past the side effect, with its runner
        assert set(resources(scan)) == {"raw_orders", "raw_customers"}
        [runner] = pipelines(scan)["shop"]["runners"]
        assert [r["dbt_command"] for r in runner["runs"]] == ["deps", "seed", "run"]
        assert "load/sources_shop.py" in scan["hashes"]
