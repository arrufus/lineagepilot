"""The workspace modules a DAG file reads in map to its DAGs and tasks (LP-7po5), as a Databricks
task's do to the task (LP-k2yn).

A helper or a constant imported from another file of the workspace was read, but the DAG's nodes
had one file, the DAG file. So a change to a module of shared commands or names mapped to no node,
and the review said nothing downstream changed. Each node now has, as files of its own, the modules
its DAG file imports or reads in, and those that they import or read in turn.
"""

from __future__ import annotations

import json
import textwrap

import pytest
from support import copy_impact_shop

from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import MetadataGraph
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.airflow.link import link_airflow
from lineagepilot_core.readers.airflow.scan import scan_airflow
from lineagepilot_core.snapshot import from_dict, to_dict

NIGHTLY = """\
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from include.commands import build
import include.callbacks

with DAG("nightly", start_date=datetime(2026, 1, 1)) as dag:
    BashOperator(task_id="build_counts", bash_command=build())
"""
COMMANDS = (
    "from include.names import COUNTS\n\ndef build():\n    return f'dbt build --select {COUNTS}'\n"
)
NAMES = "COUNTS = 'order_counts'\n"
DAG = "airflow:nightly"
TASK = "airflow:nightly.build_counts"
MODULES = ["include/commands.py", "include/callbacks.py", "include/names.py"]


def write(root, files: dict[str, str]):
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(text), encoding="utf-8")


@pytest.fixture
def root(tmp_path):
    root = copy_impact_shop(tmp_path / "impact_shop")
    write(
        root,
        {
            "dags/nightly.py": NIGHTLY,
            "include/__init__.py": "",
            "include/commands.py": COMMANDS,
            "include/names.py": NAMES,
            "include/callbacks.py": "def alert(context):\n    pass\n",
        },
    )
    return root


def linked(root) -> tuple[MetadataGraph, dict]:
    graph = index_project(root).graph
    scan = scan_airflow(root, root)
    link_airflow(graph, scan)
    return graph, scan


def mapped(graph: MetadataGraph, path: str) -> set[str]:
    return {n.id for n in graph.nodes_for_file(path)}


class TestTheModulesItReadsIn:
    def test_each_its_dag_file_imports_or_reads_in(self, root):
        graph, scan = linked(root)
        # The modules it imports, an unused one too, as Python runs it; then those they read in
        assert scan["modules"]["dags/nightly.py"] == MODULES
        for path in MODULES:
            assert {DAG, TASK} <= mapped(graph, path)
        assert {DAG, TASK} <= mapped(graph, "dags/nightly.py")

    def test_not_a_dag_file_that_does_not_import_it(self, root):
        graph, scan = linked(root)
        assert "dags/operations.py" not in scan["modules"]
        assert not any(i.startswith("airflow:operations") for i in mapped(graph, MODULES[0]))

    def test_none_outside_the_workspace(self, root):
        write(root, {"dags/nightly.py": NIGHTLY.replace("include.", "vendored.")})
        _, scan = linked(root)
        assert "dags/nightly.py" not in scan["modules"]

    def test_a_snapshot_keeps_them(self, root):
        graph, _ = linked(root)
        again = from_dict(json.loads(json.dumps(to_dict(graph))))
        assert TASK in mapped(again, "include/names.py")


class TestInTheReview:
    def test_a_change_to_a_module_of_names_is_a_change_to_its_dag_and_task(self, root):
        graph, _ = linked(root)

        def review(path: str) -> dict:
            changed = [ChangedFile(path, FileStatus.MODIFIED)]
            return review_changes(graph, changed, read_project(root))

        def but_the_file(nodes: list[dict]) -> list[dict]:
            return [{k: v for k, v in node.items() if k != "files"} for node in nodes]

        names, dag = review("include/names.py"), review("dags/nightly.py")
        assert {n["id"] for n in names["changedNodes"]} == {DAG, TASK}
        assert names["otherFiles"] == []
        # As a change to the DAG file is, with what the task runs
        assert but_the_file(names["changedNodes"]) == but_the_file(dag["changedNodes"])
        assert names["impacted"] == dag["impacted"]
