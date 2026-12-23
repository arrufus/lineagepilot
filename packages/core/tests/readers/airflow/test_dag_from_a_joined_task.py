"""A task with no DAG takes the DAG of a task it is joined to (LP-4aw).

Airflow's ``_set_relatives`` puts a task that has no DAG in the DAG of the task that ``>>``,
``<<``, ``set_upstream``, ``set_downstream`` or ``chain`` joins it to. The scanner reported such a
task with no DAG, so its dbt link was an unknown with no DAG id: one wrong identity on the first
Airflow corpus (``Kevin-Nduati/My-Spotify-Wrapped``). Its records are made where the task is
made, before the line that joins it, so the file is read again with it in that DAG.
"""

from __future__ import annotations

import shutil
import textwrap

import pytest
from airflow_support import SHOP, find_link, scan

HEAD = """\
from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.bash import BashOperator

PROJECT = "/usr/local/airflow/dags/dbt/shop"

dag = DAG("spotify", schedule=None, default_args={"owner": "data-team"})

extract = BashOperator(task_id="extract", bash_command="echo extract", dag=dag)
dbt_run = BashOperator(
    task_id="dbt_run", bash_command=f"dbt run --project-dir {PROJECT}", dag=dag
)
dbt_test = BashOperator(task_id="dbt_test", bash_command=f"dbt test --project-dir {PROJECT}")
"""


def write(root, rel, text):
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(text), encoding="utf-8")
    return path


@pytest.fixture
def ws(tmp_path):
    shutil.copytree(SHOP, tmp_path / "dags" / "dbt" / "shop")
    return tmp_path


def scan_dag(ws, body):
    return scan([str(write(ws, "dags/songs.py", body))], workspace=str(ws))


def task(result, task_id):
    [found] = [t for t in result["tasks"] if t["task_id"] == task_id]
    return found


def not_in_a_dag(result):
    return [u for u in result["unresolved"] if "not inside a resolvable DAG" in u["reason"]]


@pytest.mark.parametrize(
    "joined",
    [
        "extract >> dbt_run >> dbt_test",
        "dbt_test << dbt_run",
        "dbt_run.set_downstream(dbt_test)",
        "dbt_test.set_upstream(dbt_run)",
        "chain(extract, dbt_run, dbt_test)",
        "dbt_run >> [dbt_test]",
    ],
)
def test_a_task_with_no_dag_takes_the_dag_of_the_task_it_is_joined_to(ws, joined):
    result = scan_dag(ws, HEAD + joined + "\n")
    link = find_link(result, "spotify", "dbt_test")
    assert link["status"] == "resolved", link["unknown_reasons"]
    assert link["owner"] == "data-team"
    assert task(result, "dbt_test")["dag_id"] == "spotify"
    assert not not_in_a_dag(result)


def test_it_may_be_the_upstream_task(ws):
    body = HEAD.replace("dbt_test = BashOperator(", "dbt_seed = BashOperator(").replace(
        '"dbt_test", bash_command=f"dbt test', '"dbt_seed", bash_command=f"dbt seed'
    )
    result = scan_dag(ws, body + "dbt_seed >> dbt_run\n")
    assert find_link(result, "spotify", "dbt_seed")["dbt_command"] == "seed"


def test_it_reaches_every_task_down_a_line(ws):
    body = HEAD + textwrap.dedent("""
        docs = BashOperator(task_id="docs", bash_command=f"dbt docs generate --project-dir {PROJECT}")
        dbt_run >> dbt_test >> docs
        """)
    result = scan_dag(ws, body)
    assert task(result, "docs")["dag_id"] == "spotify"
    assert find_link(result, "spotify", "docs")["dbt_command"] == "docs generate"


def test_its_edges_are_in_that_dag(ws):
    result = scan_dag(ws, HEAD + "dbt_run >> dbt_test\n")
    [edge] = [e for e in result["dependencies"] if e["downstream"].endswith(".dbt_test")]
    assert (edge["dag_id"], edge["upstream"]) == ("spotify", "airflow:spotify.dbt_run")


def test_a_task_never_joined_is_still_in_no_dag(ws):
    result = scan_dag(ws, HEAD)
    assert task(result, "dbt_test")["dag_id"] is None
    assert find_link(result, None, "dbt_test")["status"] == "unknown"
    assert not_in_a_dag(result)


def test_a_task_joined_only_to_tasks_with_no_dag_stays_in_none(ws):
    body = HEAD + textwrap.dedent("""
        docs = BashOperator(task_id="docs", bash_command="echo docs")
        dbt_test >> docs
        """)
    result = scan_dag(ws, body)
    assert task(result, "dbt_test")["dag_id"] is None


def test_it_takes_its_dag_only_from_a_line_after_the_partner_has_one(ws):
    # Airflow refuses `dbt_test >> docs` while neither has a DAG; the scanner does not reorder
    body = HEAD + textwrap.dedent("""
        docs = BashOperator(task_id="docs", bash_command="echo docs")
        dbt_test >> docs
        dbt_run >> dbt_test
        """)
    result = scan_dag(ws, body)
    assert task(result, "dbt_test")["dag_id"] == "spotify"
    assert task(result, "docs")["dag_id"] is None


def test_the_first_dag_it_is_joined_to_is_the_one_it_takes(ws):
    body = HEAD + textwrap.dedent("""
        other = DAG("other", schedule=None)
        elsewhere = BashOperator(task_id="elsewhere", bash_command="echo", dag=other)
        dbt_run >> dbt_test
        elsewhere >> dbt_test
        """)
    result = scan_dag(ws, body)
    assert task(result, "dbt_test")["dag_id"] == "spotify"


@pytest.mark.parametrize("given", ["dag=make_dag()", "dag=None"])
def test_a_dag_given_that_is_not_known_is_not_replaced(ws, given):
    body = HEAD.replace(
        'bash_command=f"dbt test --project-dir {PROJECT}")',
        f'bash_command=f"dbt test --project-dir {{PROJECT}}", {given})',
    )
    result = scan_dag(ws, body + "dbt_run >> dbt_test\n")
    expected = "spotify" if given == "dag=None" else None
    assert task(result, "dbt_test")["dag_id"] == expected


def test_a_task_in_a_with_block_keeps_its_own_dag(ws):
    body = HEAD + textwrap.dedent("""
        with DAG("nightly", schedule=None) as nightly:
            report = BashOperator(task_id="report", bash_command="echo report")
        dbt_run >> report
        """)
    result = scan_dag(ws, body)
    assert task(result, "report")["dag_id"] == "nightly"
    assert task(result, "dbt_test")["dag_id"] is None


def test_each_call_of_a_factory_takes_its_own_dag(ws):
    body = textwrap.dedent("""
        from airflow import DAG
        from airflow.operators.bash import BashOperator

        PROJECT = "/usr/local/airflow/dags/dbt/shop"

        def pipeline(dag):
            start = BashOperator(task_id="start", bash_command="echo", dag=dag)
            run = BashOperator(task_id="run", bash_command=f"dbt run --project-dir {PROJECT}")
            start >> run

        pipeline(DAG("first", schedule=None))
        pipeline(DAG("second", schedule=None))
        """)
    result = scan_dag(ws, body)
    assert sorted(t["dag_id"] for t in result["tasks"] if t["task_id"] == "run") == [
        "first",
        "second",
    ]
    for dag_id in ("first", "second"):
        assert find_link(result, dag_id, "run")["status"] == "resolved"
