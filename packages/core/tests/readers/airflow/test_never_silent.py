"""Two silences the fresh held-out corpus found (LP-aax, corpus/README.md "After the freeze").

Both only added unknowns: what was left out in silence was reported at its line. A branch an
environment variable's default skips is now scanned, and what it creates says so (LP-246).
"""

from __future__ import annotations

import json
import shutil
import textwrap

import pytest
from airflow_support import SHOP, scan

HEADER = """\
import os
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.docker.operators.docker import DockerOperator
from cosmos import DbtTaskGroup, ProjectConfig
"""


@pytest.fixture
def ws(tmp_path):
    shutil.copytree(SHOP, tmp_path / "dbt" / "shop")
    (tmp_path / "dags").mkdir()
    return tmp_path


def run(ws, body):
    dag = ws / "dags" / "d.py"
    dag.write_text(HEADER + textwrap.dedent(body))
    return scan([str(dag)], workspace=str(ws))


def skipped(res):
    return [u for u in res["unresolved"] if "decided by an environment variable" in u["reason"]]


def test_a_branch_an_environment_default_skips_is_scanned_and_says_so(ws):
    """Each dbt operator in such a branch was an unknown at its line (08c6ee6). The branch may
    well run, so it is scanned too: what it creates is ``heuristic``, with a note naming the test
    that would have to go the other way (LP-246)."""
    res = run(
        ws,
        """
        with DAG("d") as dag:
            if os.getenv("DBT_ENABLED", "false").lower() == "true":
                BashOperator(task_id="dbt_run", bash_command="dbt run --project-dir /x/dbt/shop")
                EmptyOperator(task_id="cleanup")
            if not os.getenv("SKIP_DBT", ""):
                BashOperator(task_id="kept", bash_command="dbt run --project-dir /x/dbt/shop")
            else:
                DbtTaskGroup(group_id="g", project_config=ProjectConfig("/x/dbt/shop"))
        """,
    )
    by = {link.get("task_id") or link.get("group_id"): link for link in res["links"]}
    assert set(by) == {"dbt_run", "kept", "g"}, res["unresolved"]
    for name, test_line in (("dbt_run", 9), ("g", 12)):
        assert by[name]["confidence"] == "heuristic"
        assert any(f"test at line {test_line} goes the other way" in n for n in by[name]["notes"])
    assert by["dbt_run"]["status"] == "resolved" and by["dbt_run"]["dag_id"] == "d"
    # what the guess chose is as before
    assert not any("goes the other way" in n for n in by["kept"]["notes"])
    assert {t["task_id"] for t in res["tasks"]} >= {"dbt_run", "cleanup", "kept"}
    assert not skipped(res)


def test_what_a_skipped_branch_binds_is_not_kept(ws):
    res = run(
        ws,
        """
        SEL = "stg_orders"
        if os.getenv("ALL", ""):
            SEL = "+orders"
        with DAG("d") as dag:
            BashOperator(task_id="t", bash_command=f"dbt run -s {SEL} --project-dir /x/dbt/shop")
        """,
    )
    (link,) = res["links"]
    assert [m.split(".")[-1] for m in link["resolved_models"]] == ["stg_orders"]


def test_a_skipped_branch_that_builds_the_same_task_another_way_adds_nothing(ws):
    """``if MODE == "docker": return DockerOperator(...)`` before ``return BashOperator(...)``,
    both running one command, is one task: the one the guess chose is kept. One that runs
    something else is kept too, with its note."""
    res = run(
        ws,
        """
        MODE = os.getenv("MODE", "bash")

        def make(task_id, select):
            command = f"dbt run -s {select} --project-dir /x/dbt/shop"
            if MODE == "docker":
                return DockerOperator(task_id=task_id, image="dbt", command=command)
            if MODE == "full":
                return BashOperator(task_id=task_id, bash_command=command.replace(select, select + "+"))
            return BashOperator(task_id=task_id, bash_command=command)

        with DAG("d") as dag:
            make("t", "stg_orders")
        """,
    )
    links = res["links"]
    assert len(links) == 2, links
    chosen = [link for link in links if not any("goes the other way" in n for n in link["notes"])]
    others = [link for link in links if link not in chosen]
    assert [link["resolved_models"] for link in chosen] == [["model.shop.stg_orders"]]
    assert len(others) == 1 and "test at line 14" in " ".join(others[0]["notes"])
    assert {"model.shop.stg_orders"} < set(others[0]["resolved_models"])  # and what follows it
    assert [t["operator"] for t in res["tasks"]] == ["BashOperator"]


def test_a_branch_a_literal_decides_is_not_reported(ws):
    res = run(
        ws,
        """
        FLAG = False
        with DAG("d") as dag:
            if FLAG:
                BashOperator(task_id="dbt_run", bash_command="dbt run")
            if __name__ == "__main__":
                BashOperator(task_id="dbt_main", bash_command="dbt run")
        """,
    )
    assert not skipped(res) and not res["links"]


def test_a_docker_command_for_a_dbt_image_entrypoint_is_read(ws):
    # It was an unknown (08c6ee6); it is read as dbt's, as a pod's arguments are (LP-245)
    res = run(
        ws,
        """
        with DAG("d") as dag:
            DockerOperator(task_id="transform", image="ghcr.io/dbt-labs/dbt-postgres:1.9.latest", command="run --target dev")
            DockerOperator(task_id="docs", image="ghcr.io/dbt-labs/dbt-postgres:1.9.latest", command="docs generate")
            DockerOperator(task_id="other", image="busybox", command="echo hello")
            DockerOperator(task_id="also_other", image="busybox", command="ls -la")
        """,
    )
    (link,) = res["links"]
    assert (link["task_id"], link["dbt_command"], link["confidence"]) == (
        "transform",
        "run",
        "heuristic",
    )
    assert "assumed the image's entrypoint is dbt" in " ".join(link["notes"])
    # A sub-command that runs no nodes is not assumed: it mentions dbt, so it is said
    (u,) = [u for u in res["unresolved"] if u.get("task_id") == "docs"]
    assert "no dbt command could be read" in u["reason"] and u["mentions_dbt"]
    assert not [u for u in res["unresolved"] if u.get("task_id") in ("other", "also_other")]


def test_which_tests_a_task_runs_is_read_wherever_it_is_said(ws):
    """LP-ishc: stg_payments has one test, which tests fct_orders too, so a cautious ``dbt test``
    of it tests nothing. The argument of Cosmos and airflow-dbt-python, the task's ``env`` and a
    flag all say it, and a flag wins over ``env``."""
    res = run(
        ws,
        """
        from cosmos.operators.local import DbtTestLocalOperator
        from airflow_dbt_python.operators.dbt import DbtTestOperator
        import somewhere

        CAUTIOUS = {"DBT_INDIRECT_SELECTION": "cautious"}
        KIND = somewhere.KIND
        TEST = "cd /x/dbt/shop && dbt test -s stg_payments"
        COSMOS = {"project_dir": "/x/dbt/shop", "select": ["stg_payments"]}
        with DAG("d") as dag:
            BashOperator(task_id="usual", bash_command=TEST, env={"OTHER": "cautious"})
            BashOperator(task_id="from_env", bash_command=TEST, env=CAUTIOUS)
            BashOperator(
                task_id="flag", bash_command=TEST + " --indirect-selection eager", env=CAUTIOUS
            )
            DbtTestLocalOperator(task_id="cosmos", **COSMOS)
            DbtTestLocalOperator(task_id="cosmos_none", indirect_selection=None, **COSMOS)
            DbtTestLocalOperator(task_id="cosmos_says", indirect_selection="cautious", **COSMOS)
            DbtTestLocalOperator(task_id="cosmos_env", env=CAUTIOUS, **COSMOS)
            DbtTestLocalOperator(
                task_id="cosmos_flag",
                indirect_selection="cautious",
                dbt_cmd_flags=["--indirect-selection", "eager"],
                **COSMOS,
            )
            DbtTestOperator(task_id="python_says", indirect_selection="cautious", **COSMOS)
            DbtTestLocalOperator(task_id="not_known", indirect_selection=KIND, **COSMOS)
            BashOperator(
                task_id="env_not_known", bash_command=TEST, env={"DBT_INDIRECT_SELECTION": KIND}
            )
        """,
    )
    found = {l["task_id"]: l for l in res["links"]}
    tested = {t: l["resolved_nodes"] for t, l in found.items() if l["status"] == "resolved"}
    runs_it = ["model.shop.stg_payments"]
    assert tested == {
        "usual": runs_it,
        "from_env": [],
        "flag": runs_it,
        "cosmos": runs_it,
        "cosmos_none": runs_it,
        "cosmos_says": [],
        "cosmos_env": [],
        "cosmos_flag": runs_it,
        "python_says": [],
    }
    reasons = {u["task_id"]: (u["category"], u["reason"]) for u in res["unresolved"]}
    assert reasons["not_known"] == ("not_literal", "indirect_selection= is not literal")
    assert reasons["env_not_known"] == ("not_literal", "DBT_INDIRECT_SELECTION is not literal")


def test_the_project_s_default_selector_is_what_runs_when_nothing_is_selected(ws):
    """LP-66uw: for a dbt command, and for Cosmos where it asks ``dbt ls``. From a manifest it is
    given, and with its own parser, Cosmos takes every node."""
    shop = ws / "dbt" / "shop"
    selectors = shop / "selectors.yml"
    entry = "  - name: finance_and_children\n"
    text = selectors.read_text(encoding="utf-8")
    selectors.write_text(text.replace(entry, f"{entry}    default: true\n"), encoding="utf-8")
    made = json.loads((shop / "target" / "manifest.json").read_text(encoding="utf-8"))
    made["selectors"]["finance_and_children"]["default"] = True
    (shop / "target" / "manifest.json").write_text(json.dumps(made), encoding="utf-8")
    res = run(
        ws,
        """
        from cosmos import RenderConfig
        from cosmos.constants import LoadMode
        from cosmos.operators.local import DbtRunLocalOperator

        GIVEN = ProjectConfig("/x/dbt/shop", manifest_path="/x/dbt/shop/target/manifest.json")
        with DAG("d") as dag:
            BashOperator(task_id="bash", bash_command="cd /x/dbt/shop && dbt build")
            BashOperator(task_id="says", bash_command="cd /x/dbt/shop && dbt run -s stg_orders")
            DbtRunLocalOperator(task_id="operator", project_dir="/x/dbt/shop")
            DbtTaskGroup(group_id="usual", project_config=ProjectConfig("/x/dbt/shop"))
            DbtTaskGroup(
                group_id="dbt_ls",
                project_config=ProjectConfig("/x/dbt/shop"),
                render_config=RenderConfig(load_method=LoadMode.DBT_LS),
            )
            DbtTaskGroup(
                group_id="custom",
                project_config=ProjectConfig("/x/dbt/shop"),
                render_config=RenderConfig(load_method=LoadMode.CUSTOM),
            )
            DbtTaskGroup(group_id="manifest", project_config=GIVEN)
        """,
    )
    assert not res["unresolved"]
    links = {l.get("group_id") or l["task_id"]: l for l in res["links"]}
    chosen = links["bash"]["resolved_models"]
    assert "model.shop.fct_orders" in chosen and "model.shop.stg_orders" not in chosen
    by_default = {name for name, link in links.items() if link.get("default_selector")}
    assert by_default == {"bash", "operator", "usual", "dbt_ls"}
    assert all(links[name]["resolved_models"] == chosen for name in by_default)
    assert links["says"]["resolved_models"] == ["model.shop.stg_orders"]
    for name in ("custom", "manifest"):
        assert len(links[name]["resolved_models"]) > len(chosen)


def test_a_selector_that_names_another_is_read_as_dbt_or_as_cosmos_reads_it(ws):
    """LP-9xqb: dbt 1.12 follows its children. Cosmos, from a manifest, puts the other in its
    place, and takes no ``selector:`` in a list."""
    made = ws / "dbt" / "shop" / "target" / "manifest.json"
    raw = json.loads(made.read_text(encoding="utf-8"))
    # As dbt writes "fct_orders" in the manifest, where Cosmos takes no string (LP-ao9g)
    orders = {"method": "fqn", "value": "fct_orders"}
    raw["selectors"]["orders"] = {"name": "orders", "definition": orders}
    below = {"method": "selector", "value": "orders", "children": True}
    raw["selectors"]["below"] = {"name": "below", "definition": below}
    made.write_text(json.dumps(raw), encoding="utf-8")
    written = ws / "dbt" / "shop" / "selectors.yml"  # dbt runs by it (LP-pwr6)
    written.write_text(
        written.read_text(encoding="utf-8")
        + "  - name: orders\n    definition: fct_orders\n"
        + "  - name: below\n    definition: {method: selector, value: orders, children: true}\n",
        encoding="utf-8",
    )
    res = run(
        ws,
        """
        from cosmos import RenderConfig

        ASKED = ProjectConfig("/x/dbt/shop")
        GIVEN = ProjectConfig("/x/dbt/shop", manifest_path="/x/dbt/shop/target/manifest.json")
        BELOW = RenderConfig(selector="below")
        LISTED = RenderConfig(select=["selector:below"])
        with DAG("d") as dag:
            BashOperator(task_id="bash", bash_command="cd /x/dbt/shop && dbt run --selector below")
            DbtTaskGroup(group_id="asks", project_config=ASKED, render_config=BELOW)
            DbtTaskGroup(group_id="asks_listed", project_config=ASKED, render_config=LISTED)
            DbtTaskGroup(group_id="reads", project_config=GIVEN, render_config=BELOW)
            DbtTaskGroup(group_id="reads_listed", project_config=GIVEN, render_config=LISTED)
        """,
    )
    links = {l.get("group_id") or l["task_id"]: l for l in res["links"]}
    followed = links["bash"]["resolved_models"]
    assert len(followed) > 1 and "model.shop.fct_orders" in followed
    for name in ("asks", "asks_listed"):
        assert links[name]["resolved_models"] == followed, name
    assert links["reads"]["resolved_models"] == ["model.shop.fct_orders"]
    (refused,) = res["unresolved"]
    assert refused["category"] == "unsupported_selector"
    assert "not a method that Cosmos can use" in refused["reason"]


def test_a_dbt_retry_is_reported_unless_its_task_runs_the_models(ws):
    """LP-pvr6: what it runs again is another run's, or is the task's own and linked already."""
    res = run(
        ws,
        """
        with DAG("d") as dag:
            BashOperator(task_id="again", bash_command="dbt retry --project-dir /x/dbt/shop")
            BashOperator(
                task_id="both",
                bash_command="cd /x/dbt/shop && dbt build -s stg_orders || dbt retry",
            )
        """,
    )
    found = {(l["task_id"], l["dbt_command"]): l for l in res["links"]}
    assert found["again", "retry"]["status"] == "unknown"
    assert found["both", "retry"]["status"] == "resolved"
    assert found["both", "build"]["resolved_nodes"] == ["model.shop.stg_orders"]
    [unknown] = res["unresolved"]
    assert (unknown["task_id"], unknown["category"]) == ("again", "unsupported_selector")
    assert unknown["reason"].startswith("dbt retry runs again what failed, or was skipped, in an ")
