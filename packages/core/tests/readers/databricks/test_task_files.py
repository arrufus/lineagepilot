"""The files a task's code reads in map to the task (LP-k2yn): a module of the workspace that its
Python imports, and a notebook that its notebook runs with %run.

They were read, and their hashes kept, but a task's node had one file of its own, the one it runs.
So a change to a shared helper module, or to a notebook several tasks %run, mapped to no node, and
the review said that nothing downstream changed.
"""

from __future__ import annotations

import json

from databricks_support import JOB, JOBS, RAW_ORDERS, linked, nightly, read, task

from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import MetadataGraph
from lineagepilot_core.project import read_project
from lineagepilot_core.snapshot import from_dict, to_dict

PY = "src/run.py"
RUN = "- task_key: t\n  spark_python_task: {python_file: ../src/run.py}\n"
NB = "src/report.py"
REPORT = "- task_key: {key}\n  notebook_task:\n    notebook_path: ../src/report.py\n"
HEADER = "# Databricks notebook source\n"
CELL = "\n# COMMAND ----------\n\n"
SESSION = "from pyspark.sql import SparkSession\nspark = SparkSession.builder.getOrCreate()\n"
# Writes the table that the dbt source raw_orders reads, so the task is in the graph
LOAD = (
    "def load(spark):\n"
    "    spark.table('impact_shop.main.orders').write.saveAsTable("
    "'impact_shop.main_raw.raw_orders')\n"
)


def mapped(graph: MetadataGraph, path: str) -> set[str]:
    return {n.id for n in graph.nodes_for_file(path)}


def reports(*keys: str) -> str:
    return "".join(REPORT.format(key=key) for key in keys)


class TestTheFilesItReadsIn:
    def test_a_module_its_python_imports(self, repo):
        code = f"{SESSION}from helpers import load\nload(spark)\n"
        files = {JOBS: nightly(RUN), PY: code, "src/helpers.py": LOAD}
        graph, scan = linked(repo, files)
        assert task(scan, "t")["files"] == ["src/helpers.py"]
        assert mapped(graph, "../src/helpers.py") == {f"{JOB}.t"}
        # Its own file maps to it as before, and so do its job's
        assert f"{JOB}.t" in mapped(graph, f"../{PY}") & mapped(graph, f"../{JOBS}")

    def test_a_notebook_it_runs_with_run_and_what_that_one_imports(self, repo):
        shared = HEADER + "from helpers import load\n"
        code = HEADER + "# MAGIC %run ./shared" + CELL + "load(spark)\n"
        files = {
            JOBS: nightly(reports("t")),
            NB: code,
            "src/shared.py": shared,
            "src/helpers.py": LOAD,
        }
        graph, scan = linked(repo, files)
        assert task(scan, "t")["files"] == ["src/shared.py", "src/helpers.py"]
        for path in ("../src/shared.py", "../src/helpers.py"):
            assert mapped(graph, path) == {f"{JOB}.t"}

    def test_a_jupyter_notebook_it_runs(self, repo):
        cells = [["%run ./shared"], ["load(spark)\n"]]
        notebook = {
            "nbformat": 4,
            "cells": [{"cell_type": "code", "source": source} for source in cells],
        }
        tasks = "- task_key: t\n  notebook_task:\n    notebook_path: ../src/report.ipynb\n"
        files = {
            JOBS: nightly(tasks),
            "src/report.ipynb": json.dumps(notebook),
            "src/shared.py": HEADER + LOAD,
        }
        graph, scan = linked(repo, files)
        assert task(scan, "t")["files"] == ["src/shared.py"]
        assert mapped(graph, "../src/shared.py") == {f"{JOB}.t"}

    def test_each_task_that_runs_it(self, repo):
        code = HEADER + "# MAGIC %run ./shared" + CELL + "load(spark)\n"
        files = {JOBS: nightly(reports("a", "b")), NB: code, "src/shared.py": HEADER + LOAD}
        graph, _ = linked(repo, files)
        assert mapped(graph, "../src/shared.py") == {f"{JOB}.a", f"{JOB}.b"}

    def test_none_that_is_not_read(self, repo):
        """A %run that cannot be followed, and a module that is not in the workspace, are not
        files of the task's: they are unknowns of it."""
        code = HEADER + "# MAGIC %run ./gone" + CELL + "import requests\nspark.table('a.b.c')\n"
        record = task(read(repo, {JOBS: nightly(reports("t")), NB: code}), "t")
        assert "files" not in record and record["unknowns"]

    def test_a_snapshot_keeps_them(self, repo):
        code = f"{SESSION}from helpers import load\nload(spark)\n"
        graph, _ = linked(repo, {JOBS: nightly(RUN), PY: code, "src/helpers.py": LOAD})
        again = from_dict(json.loads(json.dumps(to_dict(graph))))
        assert mapped(again, "../src/helpers.py") == {f"{JOB}.t"}


class TestInTheReview:
    def test_a_change_to_a_helper_is_a_change_to_the_task(self, repo):
        code = HEADER + "# MAGIC %run ./shared" + CELL + "load(spark)\n"
        files = {JOBS: nightly(reports("t")), NB: code, "src/shared.py": HEADER + LOAD}
        graph, _ = linked(repo, files)
        changed = [ChangedFile("../src/shared.py", FileStatus.MODIFIED)]
        review = review_changes(graph, changed, read_project(repo / "dbt"))
        assert [n["id"] for n in review["changedNodes"]] == [f"{JOB}.t"]
        assert review["otherFiles"] == []
        # What it loads, and what reads that, are downstream of the change
        impacted = {n["id"] for n in review["impacted"]}
        assert {RAW_ORDERS, "model.impact_shop.stg_orders"} <= impacted
