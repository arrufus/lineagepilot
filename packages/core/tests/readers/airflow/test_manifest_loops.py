"""Tasks a DAG file makes one per node of a dbt manifest.json it reads when it is parsed: read
as Python reads them when the workspace has the manifest, each ``heuristic`` (LP-244)."""

from __future__ import annotations

import json
import shutil
import textwrap
from pathlib import Path

import pytest
from airflow_support import SHOP

from lineagepilot_core.readers.airflow import dag_static
from lineagepilot_core.readers.airflow.dag_static import scan_dags

# As the DAG files of the fresh corpus's harrydevforlife/building-lakehouse have it
LOOP = """
import json
import os
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

HOME = os.environ["HOME"]
dbt_path = os.path.join(HOME, "shop")
manifest_path = os.path.join(dbt_path, "target/manifest.json")

with open(manifest_path) as f:
    manifest = json.load(f)
    nodes = manifest["nodes"]

with DAG("d") as dag:
    start = EmptyOperator(task_id="start")
    dbt_tasks = dict()
    for node_id, node_info in nodes.items():
        if node_info["resource_type"] == "model":
            dbt_tasks[node_id] = BashOperator(
                task_id=".".join([node_info["package_name"], node_info["name"]]),
                bash_command=f"cd {dbt_path}" + f" && dbt run --models {node_info['name']}",
            )
    for node_id, node_info in nodes.items():
        if node_info["resource_type"] == "model":
            for upstream_node in node_info["depends_on"]["nodes"]:
                if upstream_node in dbt_tasks:
                    dbt_tasks[upstream_node] >> dbt_tasks[node_id]
    start >> list(dbt_tasks.values())
"""

MANIFEST = json.loads((SHOP / "target" / "manifest.json").read_text(encoding="utf-8"))
MODELS = {k: v for k, v in MANIFEST["nodes"].items() if v["resource_type"] == "model"}


def workspace(tmp_path: Path, dag: str = LOOP) -> Path:
    shutil.copytree(SHOP, tmp_path / "shop")
    (tmp_path / "dags").mkdir()
    (tmp_path / "dags" / "d.py").write_text(textwrap.dedent(dag), encoding="utf-8")
    return tmp_path


def scan(root: Path):
    return scan_dags(str(root), ["dags"])


class TestAManifestInTheWorkspace:
    def test_each_model_is_a_task_linked_to_it(self, tmp_path):
        result = scan(workspace(tmp_path))
        assert result["unresolved"] == []
        made = {(link["task_id"], *link["resolved_models"]) for link in result["links"]}
        by_name: dict[str, list[str]] = {}
        for unique_id, node in MODELS.items():
            by_name.setdefault(node["name"], []).append(unique_id)
        # both versions of fct_revenue have its name, so dbt runs both
        assert made == {(f"shop.{name}", *sorted(ids)) for name, ids in by_name.items()}
        for link in result["links"]:
            assert link["status"] == "resolved" and link["confidence"] == "heuristic"
            assert link["dbt_command"] == "run"
            assert link["notes"][0] == (
                "made by a pass of the for-loop at line 19: read from shop/target/manifest.json, "
                "the manifest in the workspace, as the DAG file reads it when it is parsed; the "
                "one where it runs may differ"
            )

    def test_a_node_that_is_not_a_model_makes_no_task(self, tmp_path):
        result = scan(workspace(tmp_path))
        tasks = {task["task_id"] for task in result["tasks"]}
        assert tasks == {"start"} | {f"shop.{node['name']}" for node in MODELS.values()}
        assert all(task["dynamic"] is None for task in result["tasks"])

    def test_its_dependencies_join_the_tasks_as_sure_as_the_manifest_is(self, tmp_path):
        result = scan(workspace(tmp_path))
        edges = {
            (e["upstream"].removeprefix("airflow:d."), e["downstream"].removeprefix("airflow:d."))
            for e in result["dependencies"]
        }
        assert ("shop.stg_orders", "shop.int_customer_orders") in edges
        assert ("shop.dim_customers", "shop.customer_ltv") in edges
        # a source or seed is not a task of the DAG
        assert not any("seed" in up or "source" in up for up, _ in edges)
        assert {("start", f"shop.{n['name']}") for n in MODELS.values()} <= edges
        assert all(e.get("status") is None for e in result["dependencies"])
        assert {e["confidence"] for e in result["dependencies"]} == {"heuristic"}

    @pytest.mark.parametrize(
        "read",
        [
            'manifest = json.load(open("/usr/app/shop/target/manifest.json"))',
            'manifest = json.loads(open("/usr/app/shop/target/manifest.json").read())',
            'manifest = json.loads(Path("/usr/app/shop/target/manifest.json").read_text())',
            'manifest = json.load(Path("/usr/app/shop/target/manifest.json").open())',
            'manifest = json.loads((Path("/usr/app/shop") / "target/manifest.json").read_text())',
        ],
    )
    def test_however_the_file_reads_it(self, tmp_path, read):
        dag = f"""
            import json
            from pathlib import Path
            from airflow import DAG
            from airflow.operators.bash import BashOperator
            {read}
            with DAG("d") as dag:
                for node in manifest["nodes"].values():
                    if node["resource_type"] == "model":
                        BashOperator(task_id=node["name"], bash_command="dbt run -s " + node["name"])
            """
        result = scan(workspace(tmp_path, dag))
        assert result["unresolved"] == []
        assert len(result["links"]) == len(MODELS)
        assert {link["status"] for link in result["links"]} == {"resolved"}
        assert any(
            "mapped to shop by its last 1 path component(s)" in n
            for n in result["links"][0]["notes"]
        )

    def test_another_loop_in_the_file_is_still_read_as_one(self, tmp_path):
        dag = LOOP + textwrap.dedent(
            """
            with DAG("other") as other:
                for m in models():
                    BashOperator(task_id=m, bash_command=f"dbt run -s {m}")
            """
        )
        result = scan(workspace(tmp_path, dag))
        assert not [link for link in result["links"] if link["dag_id"] == "other"]
        (made,) = [u for u in result["unresolved"] if u.get("dag_id") == "other"]
        assert "tasks created a dynamic number of times" in made["reason"]

    def test_a_comprehension_of_tasks_over_a_literal_list_makes_one_each_pass(self, tmp_path):
        dag = LOOP + textwrap.dedent(
            """
            with DAG("other") as other:
                made = [
                    BashOperator(task_id=m, bash_command=f"dbt run -s {m}")
                    for m in ["stg_orders", "stg_customers"]
                ]
            """
        )
        result = scan(workspace(tmp_path, dag))
        links = {link["task_id"]: link for link in result["links"] if link["dag_id"] == "other"}
        assert {name: link["status"] for name, link in links.items()} == {
            "stg_orders": "resolved",
            "stg_customers": "resolved",
        }
        assert not [u for u in result["unresolved"] if u.get("dag_id") == "other"]

    def test_one_that_calls_a_helper_that_makes_a_task_and_returns_nothing(self, tmp_path):
        """Not worked out as a list of None, which would make no task and say nothing (LP-nle4)."""
        dag = LOOP + textwrap.dedent(
            """
            def make(m):
                BashOperator(task_id=m, bash_command=f"dbt run -s {m}")

            with DAG("other") as other:
                [make(m) for m in ["stg_orders", "stg_customers"]]
            """
        )
        result = scan(workspace(tmp_path, dag))
        links = {link["task_id"]: link for link in result["links"] if link["dag_id"] == "other"}
        assert {name: link["status"] for name, link in links.items()} == {
            "stg_orders": "resolved",
            "stg_customers": "resolved",
        }

    def test_one_over_anything_else_is_still_dynamic(self, tmp_path):
        dag = LOOP + textwrap.dedent(
            """
            with DAG("other") as other:
                made = [BashOperator(task_id=m, bash_command=f"dbt run -s {m}") for m in models()]
            """
        )
        result = scan(workspace(tmp_path, dag))
        assert not [link for link in result["links"] if link["dag_id"] == "other"]
        (made,) = [u for u in result["unresolved"] if u.get("dag_id") == "other"]
        assert "created inside a comprehension; tasks are dynamic" in made["reason"]

    def test_a_loop_over_a_literal_list_is_run_pass_by_pass_as_no_guess(self, tmp_path):
        """Each pass makes its own task, as the file says it: as sure as the task written out, not
        ``heuristic`` as a pass over a manifest is (LP-nle4)."""
        dag = LOOP + textwrap.dedent(
            """
            with DAG("other") as other:
                last = EmptyOperator(task_id="last")
                BashOperator(task_id="alone", bash_command="dbt run -s stg_payments")
                for m in ["stg_orders", "stg_customers"]:
                    BashOperator(task_id=m, bash_command=f"dbt run -s {m}") >> last
            """
        )
        result = scan(workspace(tmp_path, dag))
        links = {link["task_id"]: link for link in result["links"] if link["dag_id"] == "other"}
        alone = links.pop("alone")
        assert sorted(links) == ["stg_customers", "stg_orders"]
        for name, link in links.items():
            assert link["status"] == "resolved" and link["confidence"] == alone["confidence"]
            assert [m.rsplit(".", 1)[-1] for m in link["resolved_models"]] == [name]
            assert link["notes"] == alone["notes"]  # no "made by a pass" of a manifest's loop
        edges = [e for e in result["dependencies"] if e["dag_id"] == "other"]
        assert sorted((e["upstream"], e["confidence"]) for e in edges) == [
            ("airflow:other.stg_customers", "declared"),
            ("airflow:other.stg_orders", "declared"),
        ]

    def test_an_environment_variables_default_is_still_a_guess(self, tmp_path):
        dag = LOOP + textwrap.dedent(
            """
            with DAG("other") as other:
                if os.environ.get("MODE", "all") == "all":
                    BashOperator(task_id="all", bash_command="dbt run")
                else:
                    BashOperator(task_id="one", bash_command="dbt run -s stg_orders")
            """
        )
        result = scan(workspace(tmp_path, dag))
        one = next(link for link in result["links"] if link["task_id"] == "one")
        assert any("goes the other way" in n for n in one["notes"])

    def test_a_test_of_what_it_holds_and_of_a_default_is_a_guess(self, tmp_path):
        dag = LOOP.replace(
            'if node_info["resource_type"] == "model":\n            dbt_tasks',
            'if node_info["resource_type"] == "model" and os.environ.get("M", "a") == "a":\n'
            "            dbt_tasks",
        )
        assert dag != LOOP
        result = scan(workspace(tmp_path, dag))
        guessed = [
            link
            for link in result["links"]
            if any("goes the other way" in n for n in link["notes"])
        ]
        assert guessed, "the branch a default skips is read as one that may run"


class TestOneItCannotRead:
    def reasons(self, result) -> list[str]:
        return [u["reason"] for u in result["unresolved"] if u["category"] == "manifest_generated"]

    def test_no_manifest_in_the_workspace(self, tmp_path):
        root = workspace(tmp_path)
        (root / "shop" / "target" / "manifest.json").unlink()
        result = scan(root)
        assert any(
            "reads a dbt manifest.json at DAG-parse time, and shop/target/manifest.json is not "
            "a file in the workspace, or is over 32 MB" in r
            for r in self.reasons(result)
        )
        # the loop's task is unknown for what the loop goes over, not for HOME (LP-244)
        assert not result["links"]
        (made,) = [u for u in result["unresolved"] if u["line"] == 21]
        assert made["category"] == "manifest_generated"
        assert "inside a for-loop (line 19)" in made["reason"]
        assert "HOME" not in made["reason"], made["reason"]

    def test_no_dbt_project_where_it_is(self, tmp_path):
        root = workspace(tmp_path, LOOP.replace('"shop")', '"elsewhere")'))
        result = scan(root)
        assert any(
            "no dbt project in the workspace is at ${HOME}/elsewhere" in r
            for r in self.reasons(result)
        ), self.reasons(result)

    def test_a_project_that_is_not_known(self, tmp_path):
        root = workspace(tmp_path, LOOP.replace("open(manifest_path)", 'open("manifest.json")'))
        (root / "other").mkdir()
        (root / "other" / "dbt_project.yml").write_text("name: other\n")
        result = scan(root)
        assert any("and its dbt project is not known" in r for r in self.reasons(result))
        assert not result["links"]

    def test_a_file_that_is_not_a_manifest(self, tmp_path):
        root = workspace(tmp_path)
        (root / "shop" / "target" / "manifest.json").write_text('{"metadata": {}}')
        assert any("is not a dbt manifest" in r for r in self.reasons(scan(root)))

    def test_a_file_that_is_not_json(self, tmp_path):
        root = workspace(tmp_path)
        (root / "shop" / "target" / "manifest.json").write_text("{not json")
        assert any("is not JSON" in r for r in self.reasons(scan(root)))

    def test_one_too_large_to_read(self, tmp_path, monkeypatch):
        monkeypatch.setattr(dag_static, "MAX_MANIFEST_VALUES", 100)
        result = scan(workspace(tmp_path))
        assert any("holds more than 100 values" in r for r in self.reasons(result))
        assert not result["links"]

    def test_reading_it_costs_the_files_steps(self, tmp_path, monkeypatch):
        monkeypatch.setattr(dag_static, "MANIFEST_VALUES_PER_STEP", 1)
        monkeypatch.setattr(dag_static, "MAX_STEPS", 2_000)
        result = scan(workspace(tmp_path))
        assert any("analysis stopped after 2000 steps" in u["reason"] for u in result["unresolved"])
        assert not result["links"]
