"""With the default folders, a workspace with no folder called dags that holds a DAG file is read
as the DAG folder itself, as a repository git-sync puts there is (LP-nqk)."""

from __future__ import annotations

import shutil
from pathlib import Path

from airflow_support import SHOP

from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.airflow.dag_static import (
    DEFAULT_DAG_FOLDERS,
    NO_DAG_MADE,
    WHOLE_WORKSPACE,
    scan_dags,
)
from lineagepilot_core.readers.airflow.link import link_airflow
from lineagepilot_core.readers.airflow.reader import AirflowReader
from lineagepilot_core.readers.airflow.scan import scan_airflow

DAG = (
    "from airflow import DAG\n"
    "from airflow.operators.bash import BashOperator\n"
    "with DAG('d'):\n"
    "    BashOperator(task_id='t', bash_command='dbt run --project-dir shop --select stg_orders')\n"
)
HELPER = "def rows():\n    return []\n"
# A module of a library, or a SubDAG's: it mentions DAGs and Airflow, but makes a DAG only when
# something calls it
FACTORY = (
    "from airflow import DAG\n"
    "from airflow.operators.bash import BashOperator\n"
    "def make(name):\n"
    "    with DAG(name) as dag:\n"
    "        BashOperator(task_id='t', bash_command='dbt run --project-dir shop')\n"
    "    return dag\n"
)


def workspace(tmp_path: Path, **files: str) -> Path:
    """A workspace with the shop project in shop/, and these files: a name's __ is a /."""
    shutil.copytree(SHOP, tmp_path / "shop")
    for name, text in files.items():
        path = tmp_path / name.replace("__", "/")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return tmp_path


def scan(root: Path, folders=DEFAULT_DAG_FOLDERS):
    return scan_dags(str(root), folders)


class TestNoFolderCalledDags:
    def test_the_workspace_is_read_and_the_scan_says_so(self, tmp_path):
        result = scan(workspace(tmp_path, **{"load.py": DAG}))
        assert list(result["files"]) == ["load.py"]
        assert result["folders"] == ["."] and result["whole_workspace"] is True
        assert result["patterns"] == ["**/dags"]
        assert result["problems"][0] == WHOLE_WORKSPACE
        [link] = result["links"]
        assert link["status"] == "resolved" and link["task_id"] == "t"
        assert link["resolved_models"] == ["model.shop.stg_orders"]

    def test_in_a_folder_of_another_name(self, tmp_path):
        result = scan(workspace(tmp_path, **{"pipelines__nightly__load.py": DAG}))
        assert list(result["files"]) == ["pipelines/nightly/load.py"]
        assert result["whole_workspace"] is True

    def test_a_folder_called_dags_with_no_dag_file_in_it_is_no_different(self, tmp_path):
        result = scan(workspace(tmp_path, **{"dags__helpers.py": HELPER, "load.py": DAG}))
        assert list(result["files"]) == ["load.py"]
        assert result["whole_workspace"] is True
        assert {
            "path": "dags/helpers.py",
            "why": "Airflow safe-mode heuristic (no 'dag' and 'airflow')",
        } in result["skipped"]

    def test_airflows_heuristic_and_its_ignore_file_still_apply(self, tmp_path):
        root = workspace(
            tmp_path,
            **{
                "load.py": DAG,
                "helpers.py": HELPER,
                "old__load.py": DAG,
                ".airflowignore": "old\n",
            },
        )
        result = scan(root)
        assert list(result["files"]) == ["load.py"]
        why = {s["path"]: s["why"] for s in result["skipped"]}
        assert why["helpers.py"] == "Airflow safe-mode heuristic (no 'dag' and 'airflow')"
        assert why["old"] == ".airflowignore"

    def test_the_dbt_project_and_python_environments_are_not_read(self, tmp_path):
        root = workspace(
            tmp_path,
            **{
                "load.py": DAG,
                "shop__models__py_model.py": DAG,
                "env__pyvenv.cfg": "home = /usr/bin\n",
                "env__lib__python3.11__site-packages__airflow__dag.py": DAG,
                "vendor__site-packages__plugin.py": DAG,
                ".venv__lib__dag.py": DAG,
            },
        )
        result = scan(root)
        assert list(result["files"]) == ["load.py"]
        why = {s["path"]: s["why"] for s in result["skipped"]}
        assert why["shop"] == "dbt project directory"
        assert why["env"] == why["vendor/site-packages"] == "a Python environment's packages"

    def test_the_summary_says_the_workspace_was_read(self, tmp_path):
        root = workspace(tmp_path, **{"load.py": DAG})
        graph = index_project(root / "shop").graph
        summary = link_airflow(graph, scan_airflow(root / "shop", root))
        assert summary.analysed and summary.dag_files == 1 and summary.reason is None
        assert summary.folders == (".",)
        assert WHOLE_WORKSPACE in summary.problems


class TestOnlyAFileThatMakesADagIsADagFile:
    def test_a_module_whose_dag_is_made_in_a_function_never_called_is_not(self, tmp_path):
        root = workspace(tmp_path, **{"load.py": DAG, "lib__factory.py": FACTORY})
        result = scan(root)
        assert list(result["files"]) == ["load.py"]
        assert {"path": "lib/factory.py", "why": NO_DAG_MADE} in result["skipped"]
        assert result["stats"]["files_scanned"] == 1
        assert all(u["location"]["file"] == "load.py" for u in result["unresolved"])

    def test_a_dag_made_by_calling_one_at_module_level_is(self, tmp_path):
        made = FACTORY + "dag = make('nightly')\n"
        result = scan(workspace(tmp_path, **{"lib__factory.py": made}))
        assert list(result["files"]) == ["lib/factory.py"]
        assert [d["dag_id"] for d in result["dags"]] == ["nightly"]

    def test_a_dag_made_by_a_factory_it_imports_is(self, tmp_path):
        root = workspace(
            tmp_path,
            **{
                "lib____init__.py": "",
                "lib__factory.py": FACTORY,
                "load.py": "from airflow import DAG\nfrom lib.factory import make\ndag = make('n')\n",
            },
        )
        result = scan(root)
        assert list(result["files"]) == ["load.py"]
        assert [d["dag_id"] for d in result["dags"]] == ["n"]

    def test_in_the_folders_set_every_file_is_still_read(self, tmp_path):
        root = workspace(tmp_path, **{"dags__d.py": DAG, "dags__factory.py": FACTORY})
        result = scan(root, ["dags"])
        assert sorted(result["files"]) == ["dags/d.py", "dags/factory.py"]
        assert all(s["why"] != NO_DAG_MADE for s in result["skipped"])

    def test_a_file_the_scanner_fails_on_is_kept(self, tmp_path, monkeypatch):
        from lineagepilot_core.readers.airflow import dag_static

        def fail(self):
            raise RuntimeError("a bug")

        monkeypatch.setattr(dag_static.FileScanner, "run", fail)
        result = scan(workspace(tmp_path, **{"load.py": DAG}))
        assert list(result["files"]) == ["load.py"]
        [record] = result["unresolved"]
        assert record["reason"] == "the scanner failed on this file: RuntimeError"


class TestAFolderCalledDagsWithADagFile:
    def test_only_it_is_read(self, tmp_path):
        result = scan(workspace(tmp_path, **{"dags__d.py": DAG, "load.py": DAG}))
        assert list(result["files"]) == ["dags/d.py"]
        assert result["folders"] == ["dags"] and result["whole_workspace"] is False
        assert WHOLE_WORKSPACE not in result["problems"]


class TestFoldersThatAreSet:
    def test_are_not_left_for_the_workspace(self, tmp_path):
        result = scan(workspace(tmp_path, **{"load.py": DAG}), ["pipelines"])
        assert result["files"] == {} and result["whole_workspace"] is False
        assert WHOLE_WORKSPACE not in result["problems"]

    def test_the_default_written_another_way_is_the_default(self, tmp_path):
        result = scan(workspace(tmp_path, **{"load.py": DAG}), ["**/dags/", "**/dags"])
        assert list(result["files"]) == ["load.py"] and result["whole_workspace"] is True

    def test_the_workspace_set_is_read_once(self, tmp_path):
        result = scan(workspace(tmp_path, **{"load.py": DAG}), ["."])
        assert list(result["files"]) == ["load.py"] and result["whole_workspace"] is False


class TestNoDagFileAnywhere:
    def test_the_reason_says_where_it_looked(self, tmp_path):
        root = workspace(tmp_path, **{"helpers.py": HELPER})
        result = scan_airflow(root / "shop", root)
        assert result["files"] == {} and result["whole_workspace"] is True
        summary = link_airflow(index_project(root / "shop").graph, result)
        assert not summary.analysed and summary.folders == (".",)
        assert summary.reason == (
            "no DAG files were found in **/dags or anywhere else in the workspace"
        )

    def test_with_folders_set_the_reason_is_as_it_was(self, tmp_path):
        root = workspace(tmp_path, **{"helpers.py": HELPER})
        summary = link_airflow(
            index_project(root / "shop").graph, scan_airflow(root / "shop", root, ["pipelines"])
        )
        assert summary.folders == ("pipelines",)
        assert summary.reason == (
            "no DAG files were found in pipelines; set lineagePilot.airflow.dagFolders if they "
            "are elsewhere"
        )


class TestTheEditorWatches:
    READER = AirflowReader()
    DEFAULT = list(DEFAULT_DAG_FOLDERS)

    def test_every_python_file_with_the_default(self):
        assert self.READER.watch_globs(self.DEFAULT) == ["**/*.py"]
        for owned in ("load.py", "pipelines/load.py", "team/dags/d.py", "include/helpers.py"):
            assert self.READER.owns(owned, self.DEFAULT), owned

    def test_not_a_file_in_a_folder_the_scan_never_reads(self):
        for left in (
            ".venv/lib/dag.py",
            "venv/lib/dag.py",
            "env/lib/python3.11/site-packages/dag.py",
            "node_modules/x/dag.py",
            "dags/__pycache__/d.py",
            "dags/d.txt",
        ):
            assert not self.READER.owns(left, self.DEFAULT), left
            assert not self.READER.owns(left, ["dags", "."]), left

    def test_only_the_folders_set_otherwise(self):
        assert self.READER.watch_globs(["dags"]) == ["dags/**/*.py"]
        assert self.READER.owns("dags/d.py", ["dags"])
        assert not self.READER.owns("load.py", ["dags"])
