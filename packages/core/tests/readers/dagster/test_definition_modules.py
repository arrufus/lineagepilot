"""The workspace modules a Dagster definitions file reads in map to what it defines (LP-7po5), as a
Databricks task's do to the task (LP-k2yn).

The ``DbtProject`` that a ``@dbt_assets`` file imports, or a module of selections it reads, was
read, but the definition's node had one file, the one it is written in. So a change to one mapped
to no node. Each node now has, as files of its own, the modules its file imports or reads in, and
those that they import or read in turn.
"""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from support import copy_impact_shop

from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import MetadataGraph
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.dagster.reader import DagsterReader
from lineagepilot_core.snapshot import from_dict, to_dict

READER = DagsterReader()
PROJECT = """\
from pathlib import Path
from dagster_dbt import DbtProject

shop = DbtProject(project_dir=Path(__file__).joinpath("..", "..", "..", "dbt").resolve())
"""
ASSETS = """\
from dagster_dbt import DbtCliResource, dbt_assets
from .project import shop
from .selects import ORDERS

@dbt_assets(manifest=shop.manifest_path, select=ORDERS)
def shop_assets(context, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()
"""
SELECTS = "ORDERS = '+orders'\n"
MODULES = ["orch/shop/project.py", "orch/shop/selects.py"]


def write(root: Path, files: dict[str, str]) -> None:
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(text), encoding="utf-8")


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    copy_impact_shop(root / "dbt")
    write(
        root,
        {
            "orch/shop/__init__.py": "",
            "orch/shop/project.py": PROJECT,
            "orch/shop/assets.py": ASSETS,
            "orch/shop/selects.py": SELECTS,
        },
    )
    return root


def linked(repo: Path) -> tuple[MetadataGraph, dict]:
    scan = READER.read(repo / "dbt", repo, ["."], None)
    graph = index_project(repo / "dbt").graph
    READER.link(graph, scan)
    return graph, scan


def defined(graph: MetadataGraph, path: str) -> set[str]:
    return {n.id for n in graph.nodes_for_file(path) if n.tool == "dagster"}


class TestTheModulesItReadsIn:
    def test_each_its_file_imports_or_reads_in(self, repo):
        graph, scan = linked(repo)
        assert scan["modules"]["orch/shop/assets.py"] == MODULES
        made = defined(graph, "../orch/shop/assets.py")
        assert made
        for path in MODULES:
            assert defined(graph, f"../{path}") == made

    def test_not_one_its_file_does_not_import(self, repo):
        write(
            repo,
            {
                "orch/shop/assets.py": ASSETS.replace(
                    ".selects import ORDERS", ".project import shop as again"
                ).replace("select=ORDERS", "select='+orders'")
            },
        )
        graph, scan = linked(repo)
        assert scan["modules"]["orch/shop/assets.py"] == ["orch/shop/project.py"]
        assert defined(graph, "../orch/shop/selects.py") == set()

    def test_a_snapshot_keeps_them(self, repo):
        graph, _ = linked(repo)
        again = from_dict(json.loads(json.dumps(to_dict(graph))))
        assert defined(again, "../orch/shop/selects.py") == defined(graph, "../orch/shop/assets.py")


class TestInTheReview:
    def test_a_change_to_its_selections_is_a_change_to_the_definition(self, repo):
        graph, _ = linked(repo)
        changed = [ChangedFile("../orch/shop/selects.py", FileStatus.MODIFIED)]
        review = review_changes(graph, changed, read_project(repo / "dbt"))
        made = defined(graph, "../orch/shop/assets.py")
        assert {n["id"] for n in review["changedNodes"]} == made
        assert review["otherFiles"] == []
