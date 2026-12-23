"""Scoring the Databricks reader on its held-out corpus (task 10.9): corpus/databricks/tool.py,
with the shared corpus/dbt_files.py.

The corpus needs third-party repositories, so it is scored by hand, never in CI. These tests
score the reader offline, on fixtures/impact-shop's bundle, with labels written here in the
corpus's format (corpus/databricks/README.md), against the manifest impact-shop commits and
against one written from its files.
"""

from __future__ import annotations

import json
import re
import shutil
import sys
from pathlib import Path

import pytest
from support import IMPACT_SHOP

from lineagepilot_core.readers.databricks import link

CORPUS = Path(__file__).resolve().parents[3] / "corpus"
sys.path.insert(0, str(CORPUS))
import score  # noqa: E402

REPO = "example/impact-shop"
FROM_FILES = {"adapter": "duckdb", "database": "impact_shop", "schema": "main"}
COMMITTED = {"manifest": "target/manifest.json", "catalog": "target/catalog.json"}
JOB_FILE = "resources/nightly.job.yml"


@pytest.fixture
def databricks(tmp_path, monkeypatch):
    found = score.tool("databricks")
    targets = tmp_path / "targets.json"
    targets.write_text(json.dumps({REPO: {".": FROM_FILES}}), encoding="utf-8")
    monkeypatch.setattr(found, "TARGETS", targets)
    return found


def use(databricks, **entries: dict) -> None:
    found = {name.replace("root", "."): entry for name, entry in entries.items()}
    databricks.TARGETS.write_text(json.dumps({REPO: found}), encoding="utf-8")


@pytest.fixture
def work(tmp_path):
    """impact-shop checked out as fetch would leave a repository."""
    target = tmp_path / "work" / "example_impact-shop"
    shutil.copytree(
        IMPACT_SHOP,
        target,
        ignore=shutil.ignore_patterns("dags", "dagster", "variants", "changes", "looker"),
    )
    return tmp_path / "work"


def shop(work: Path) -> Path:
    return work / "example_impact-shop"


def unread(work: Path) -> None:
    """The notebook customer_scores runs reads a table that only a run names: an unknown."""
    notebook = "# Databricks notebook source\nspark.table(dbutils.widgets.get('table'))\n"
    (shop(work) / "src" / "customer_scores.py").write_text(notebook, encoding="utf-8")


NOTHING = {"models": [], "other_nodes": [], "sources": []}


def task(key: str, task_type: str, job: str = "nightly", **fields) -> dict:
    return {
        "id": f"job_task:{job}.{key}",
        "unit": "job_task",
        "bundle": "databricks.yml",
        "file": JOB_FILE,
        "line": 1,
        "job": job,
        "task_key": key,
        "task_type": task_type,
        "project_path": ".",
        "package": "impact_shop",
        "expect": "resolved",
        "unknown_reason": None,
        "runs": {"models": [], "other_nodes": []},
        "reads": NOTHING,
        "writes": {"sources": []},
        "reason": "written for the test",
        **fields,
    }


def dataset(name: str, **fields) -> dict:
    return {
        "id": f"pipeline_table:landing.{name}",
        "unit": "pipeline_table",
        "bundle": "databricks.yml",
        "file": "src/landing/customers.sql",
        "line": 1,
        "pipeline": "landing",
        "dataset": name,
        "project_path": ".",
        "package": "impact_shop",
        "expect": "resolved",
        "unknown_reason": None,
        "loads": {"sources": []},
        "reads": NOTHING,
        "reason": "written for the test",
        **fields,
    }


def label(*links: dict, projects: tuple[str, ...] = (".",)) -> dict:
    return {
        "repo": REPO,
        "url": "https://example.invalid/impact-shop",
        "sha": "0" * 40,
        "dbt_projects": list(projects),
        "out_of_scope": [],
        "links": list(links),
    }


BUILT = ["broken_report", "customer_revenue", "order_counts", "orders", "revenue_tiers"]
LOAD = task("load_orders", "sql_task", writes={"sources": ["shop.raw_orders"]})
BUILD = task("build", "dbt_task", runs={"models": BUILT, "other_nodes": []})
# The reader reads what a Python notebook reads (LP-p38q)
SCORES = task("customer_scores", "notebook_task", reads={**NOTHING, "models": ["customer_revenue"]})
REPORT = task("revenue_report", "sql_task", reads={**NOTHING, "models": ["customer_revenue"]})
FILES = dataset("customer_files", expect="none")
CUSTOMERS = dataset("raw_customers", loads={"sources": ["shop.raw_customers"]})
OPEN_ORDERS = dataset("open_orders", reads={**NOTHING, "models": ["orders"]})
# The reader keeps the schema the dataset is written with
BY_CUSTOMER = dataset("open_orders_by_customer", expect="none")
BEST = dataset("best_customers", reads={**NOTHING, "models": ["customer_revenue"]})
EVERY = (LOAD, BUILD, SCORES, REPORT, FILES, CUSTOMERS, OPEN_ORDERS, BY_CUSTOMER, BEST)


def scored(databricks, work: Path, *links: dict, **more) -> tuple[dict[str, dict], dict]:
    found = score.evaluate(databricks, "databricks", [label(*links, **more)], work)
    (repo,) = found["repos"]
    scan = repo["default_paths"]
    return {row["id"].partition(":")[2]: row for row in scan["rows"]}, {
        **scan,
        "summary": found["summary"]["default_paths"],
    }


@pytest.mark.parametrize("entry", [FROM_FILES, COMMITTED], ids=["written", "committed"])
def test_a_repository_is_scored_unit_by_unit(databricks, work, entry):
    use(databricks, root=entry)
    rows, found = scored(databricks, work, *EVERY)
    outcomes = {name: row["outcome"] for name, row in rows.items()}
    assert set(outcomes.values()) == {"correct"}, rows
    assert rows["nightly.build"]["confidence"] == "inferred"
    assert found["false_positives"] == found["unexpected_unknown_links"] == []
    assert found["metrics"]["miss_rate"] == 0.0
    assert found["metrics"]["units_read"] == 9
    by_type = found["summary"]["by_type"]
    assert by_type["pipeline_table"]["expected_links"] == 5
    assert by_type["sql_task"]["correct"] == 2


def test_an_unknown_that_the_label_expects(databricks, work):
    unread(work)
    unknown = {**SCORES, "expect": "unknown", "unknown_reason": "a widget", "reads": NOTHING}
    rows, found = scored(databricks, work, unknown)
    assert rows["nightly.customer_scores"]["outcome"] == "unknown_legit"
    assert found["unexpected_unknown_links"] == []


def test_each_list_is_compared_with_its_own(databricks, work):
    """What a task writes is not what it reads, and a model too few or too many is a miss."""
    rows, _ = scored(
        databricks,
        work,
        {**LOAD, "reads": {**NOTHING, "sources": ["shop.raw_orders"]}, "writes": {"sources": []}},
        {**BUILD, "runs": {"models": [*BUILT[1:], "stg_orders"], "other_nodes": []}},
    )
    assert rows["nightly.load_orders"]["reason"] == "wrong node set"
    assert rows["nightly.load_orders"]["wrong"] == {
        "reads": {"missing": ["source:shop.raw_orders"], "extra": []},
        "writes": {"missing": [], "extra": ["source:shop.raw_orders"]},
    }
    assert rows["nightly.build"]["wrong"] == {
        "runs": {"missing": ["stg_orders"], "extra": ["broken_report"]}
    }


def test_a_link_where_the_label_expects_none_is_a_miss_and_a_false_positive(databricks, work):
    unread(work)
    links = [link for link in EVERY if link not in (REPORT, CUSTOMERS, SCORES)]
    rows, found = scored(databricks, work, *links, {**REPORT, "expect": "none"})
    row = rows["nightly.revenue_report"]
    assert (row["outcome"], row["reason"]) == ("miss", "linked where the label expects no link")
    assert row["got"] == {"reads": ["customer_revenue"]}
    # With the dataset no label expects; a task with only an unknown is listed apart
    assert [(f["id"], f["why"]) for f in found["false_positives"]] == [
        ("job_task:nightly.revenue_report", "the label expects no link"),
        ("pipeline_table:landing.raw_customers", "no label expects it"),
    ]
    assert [u["id"] for u in found["unexpected_unknown_links"]] == [
        "job_task:nightly.customer_scores"
    ]
    assert found["metrics"]["false_positives"] == 2


def test_an_unknown_answers_only_a_label_that_expects_one(databricks, work):
    unread(work)
    rows, _ = scored(
        databricks,
        work,
        {**SCORES, "expect": "none"},
        {**REPORT, "expect": "unknown"},
        {**FILES, "expect": "unknown"},
    )
    assert {name: row["reason"] for name, row in rows.items()} == {
        "nightly.customer_scores": "unknown where the label expects no link",
        "nightly.revenue_report": "resolved to a guess where only unknown is correct",
        "landing.customer_files": "silently dropped: no link and no unknown",
    }
    reads = {**NOTHING, "models": ["orders"]}
    rows, _ = scored(databricks, work, {**SCORES, "expect": "resolved", "reads": reads})
    assert rows["nightly.customer_scores"]["reason"] == "unknown"
    assert (
        "the widget table is given when the job runs" in rows["nightly.customer_scores"]["detail"]
    )


def test_a_unit_the_reader_does_not_find_or_links_to_nothing_is_a_miss(databricks, work):
    models = {**NOTHING, "models": ["orders"]}
    rows, _ = scored(
        databricks,
        work,
        {**task("gone", "dbt_task"), "runs": {"models": ["orders"], "other_nodes": []}},
        {**FILES, "expect": "resolved", "reads": models},
        task("other_bundle", "dbt_task", bundle="other/databricks.yml", expect="none"),
    )
    assert rows["nightly.gone"]["reason"] == "not found: no record"
    assert rows["landing.customer_files"]["reason"] == "linked to nothing, and no unknown"
    assert rows["nightly.other_bundle"]["outcome"] == "correct"


def add_job(work: Path, text: str) -> None:
    (shop(work) / "resources" / "more.job.yml").write_text(text, encoding="utf-8")


MORE = """
resources:
  jobs:
    more:
      tasks:
        - task_key: install
          dbt_task:
            project_directory: ../
            commands: [dbt deps]
        - task_key: seeds
          dbt_task:
            project_directory: ../
            commands: [dbt seed]
        - task_key: wheel
          python_wheel_task: {package_name: shop, entry_point: main}
"""
SECOND = """
resources:
  jobs:
    more:
      tasks:
        - task_key: second
          dbt_task:
            project_directory: ../second
            commands: [dbt run]
"""


def test_a_task_that_runs_dbt_and_builds_nothing_is_resolved_with_empty_lists(databricks, work):
    add_job(work, MORE)
    rows, found = scored(
        databricks,
        work,
        *EVERY,
        task("install", "dbt_task", job="more"),
        task("wheel", "python_wheel_task", job="more"),
        task("seeds", "dbt_task", job="more", runs={"models": [], "other_nodes": ["seed.other"]}),
    )
    assert rows["more.install"]["outcome"] == "correct"
    # A task whose code is not read does not say it runs dbt
    assert rows["more.wheel"]["outcome"] == "miss"
    assert rows["more.wheel"]["reason"] == "its code is not read: counted only"
    # A label that names only seeds is compared by them
    assert rows["more.seeds"]["outcome"] == "miss"
    assert found["false_positives"] == []


PYTHON_ONLY = """
resources:
  jobs:
    more:
      tasks:
        - task_key: runner
          spark_python_task: {python_file: ../src/runner.py, parameters: [build]}
        - task_key: other
          spark_python_task: {python_file: ../src/other.py}
"""


@pytest.mark.parametrize("counts", [True, False])
def test_a_task_not_read_is_called_counted_only_when_the_status_counts_it(
    databricks, work, monkeypatch, counts
):
    """The reader that was frozen counted only the tasks of the jobs in the graph, so nothing said
    that the Python of a job where nothing else touches dbt was not read."""
    if not counts:
        monkeypatch.setattr(link._Linker, "_count_not_read", lambda self, record: None)
    add_job(work, PYTHON_ONLY)
    runner = task("runner", "spark_python_task", job="more")
    runs = {"models": ["orders"], "other_nodes": []}
    why = "its code is not read: counted only" if counts else databricks.LEFT_OUT
    for expected in ({"runs": runs}, {"expect": "unknown"}):
        rows, found = scored(databricks, work, *EVERY, {**runner, **expected})
        assert (rows["more.runner"]["outcome"], rows["more.runner"]["reason"]) == ("miss", why)
        assert found["metrics"]["units_only_counted"] == (2 if counts else 0)
        assert found["metrics"]["units_not_read_and_left_out"] == (0 if counts else 2)
    # In a job with a dbt task both are counted, also where the label expects an unknown
    runs_dbt = "{project_directory: ../, commands: [dbt run]}"
    add_job(work, f"{PYTHON_ONLY}        - task_key: dbt\n          dbt_task: {runs_dbt}\n")
    rows, found = scored(databricks, work, *EVERY, {**runner, "expect": "unknown"})
    assert rows["more.runner"]["reason"] == "its code is not read: counted only"
    assert found["metrics"]["units_only_counted"] == 2
    assert found["metrics"]["units_not_read_and_left_out"] == 0


TESTS = """
resources:
  jobs:
    checks:
      tasks:
        - task_key: test
          dbt_task:
            project_directory: ../
            commands: [dbt test]
        - task_key: run_then_test
          dbt_task:
            project_directory: ../
            commands: [dbt run --select customer_revenue stg_once, dbt test]
        - task_key: refresh
          pipeline_task:
            pipeline_id: ${resources.pipelines.landing.id}
"""


def test_what_is_only_tested_or_ephemeral_is_left_out_as_the_labels_leave_it(databricks, work):
    """The labels list what a task builds: a test builds nothing, nor does an ephemeral model."""
    add_job(work, TESTS)
    (shop(work) / "models" / "marts" / "stg_once.sql").write_text(
        "{{ config(materialized='ephemeral') }} select 1", encoding="utf-8"
    )
    runs = {"models": ["customer_revenue"], "other_nodes": []}
    reads = {**NOTHING, "models": ["customer_revenue", "orders"]}
    rows, _ = scored(
        databricks,
        work,
        task("test", "dbt_task", job="checks"),
        task("run_then_test", "dbt_task", job="checks", runs=runs),
        # It does what the datasets of the pipeline it refreshes do
        task(
            "refresh",
            "pipeline_task",
            job="checks",
            reads=reads,
            writes={"sources": ["shop.raw_customers"]},
        ),
    )
    assert {name: row["outcome"] for name, row in rows.items()} == {
        "checks.test": "correct",
        "checks.run_then_test": "correct",
        "checks.refresh": "correct",
    }, rows
    assert rows["checks.test"]["only_tested"] == ["orders"]
    assert rows["checks.run_then_test"]["only_tested"] == ["orders"]
    assert rows["checks.run_then_test"]["ephemeral"] == ["stg_once"]
    # It is a link all the same, where the label expects none
    rows, _ = scored(databricks, work, task("test", "dbt_task", job="checks", expect="none"))
    assert rows["checks.test"]["got"] == {"only_tested": ["orders"]}


def test_a_task_that_runs_a_job_does_what_its_tasks_do(databricks, work):
    """As the fresh corpus's convention labels it: what each task of the job it runs does,
    pipelines included, with what is only tested or ephemeral left out of them all (LP-yn14)."""
    add_job(
        work,
        TESTS
        + """
    weekly:
      tasks:
        - task_key: checks
          run_job_task: {job_id: "${resources.jobs.checks.id}"}
    monthly:
      tasks:
        - task_key: weekly
          run_job_task: {job_id: "${resources.jobs.weekly.id}"}
""",
    )
    (shop(work) / "models" / "marts" / "stg_once.sql").write_text(
        "{{ config(materialized='ephemeral') }} select 1", encoding="utf-8"
    )
    does = {
        "runs": {"models": ["customer_revenue"], "other_nodes": []},
        "reads": {**NOTHING, "models": ["customer_revenue", "orders"]},
        "writes": {"sources": ["shop.raw_customers"]},
    }
    rows, _ = scored(
        databricks,
        work,
        task("checks", "run_job_task", job="weekly", **does),
        task("weekly", "run_job_task", job="monthly", **does),
    )
    for name in ("weekly.checks", "monthly.weekly"):
        row = rows[name]
        assert row["outcome"] == "correct", row
        assert (row["only_tested"], row["ephemeral"]) == (["orders"], ["stg_once"])


def test_seeds_and_snapshots_are_scored_apart_from_models(databricks, work):
    others = {"models": BUILT, "other_nodes": ["seed.raw_orders"]}
    rows, found = scored(databricks, work, {**BUILD, "runs": others})
    assert rows["nightly.build"]["outcome"] == "correct"
    assert rows["nightly.build"]["other_nodes_diff"] == {
        "runs": {"missing": ["seed.raw_orders"], "extra": []}
    }
    assert found["metrics"]["other_nodes_wrong"] == 1


def test_a_link_is_compared_in_its_own_dbt_project_s_graph(databricks, work):
    add_job(work, SECOND)
    second = shop(work) / "second"
    (second / "models").mkdir(parents=True)
    (second / "dbt_project.yml").write_text("name: second\n", encoding="utf-8")
    (second / "models" / "only_here.sql").write_text("select 1", encoding="utf-8")
    use(databricks, root=FROM_FILES, second={**FROM_FILES, "schema": "second"})
    runs = {"models": ["only_here"], "other_nodes": []}
    here = task("second", "dbt_task", job="more", project_path="second", runs=runs)
    projects = (".", "second")
    rows, _ = scored(databricks, work, *EVERY, here, projects=projects)
    assert rows["more.second"]["outcome"] == "correct", rows["more.second"]
    assert rows["nightly.build"]["outcome"] == "correct"
    rows, _ = scored(databricks, work, {**here, "project_path": "."}, projects=projects)
    assert rows["more.second"]["reason"] == "wrong project"
    assert rows["more.second"]["also_linked_in"] == ["second"]


def test_a_project_with_no_target_is_refused(databricks, work):
    use(databricks, elsewhere=FROM_FILES)
    with pytest.raises(SystemExit, match="no entry for example/impact-shop"):
        scored(databricks, work, LOAD)


def test_the_databricks_reader_s_hash_covers_its_linker_and_what_it_leans_on(databricks):
    files = {p.relative_to(score.CORE).as_posix() for p in score.hash_files(databricks)}
    assert {
        "readers/databricks/link.py",
        "readers/databricks/scan.py",
        "readers/common/references.py",
        "readers/common/dbt_commands.py",
        "parsers/sql_lineage.py",
        "parsers/dbt_parser.py",
        "graph/ids.py",
    } <= files


def test_the_frozen_hash_is_the_one_tool_py_records(databricks):
    """The reader scored is the reader frozen: a change to it after the freeze shows here, and
    needs a new freeze and a new run, not an edit of the old one's result."""
    recorded = re.search(r"reader_sha256 ([0-9a-f]{64})", databricks.__doc__ or "")
    assert recorded is not None
    results = CORPUS / "databricks" / "results"
    of = {
        result.name: json.loads(result.read_text(encoding="utf-8"))["reader_sha256"]
        for result in results.glob("*.json")
    }
    # Those named for what came after the freeze are a changed reader's, on seen repositories
    frozen = {name: sha for name, sha in of.items() if not name.startswith("after-")}
    assert {"first.json", "rescored.json"} <= set(frozen)
    assert set(frozen.values()) == {recorded.group(1)}
    assert recorded.group(1) not in {sha for name, sha in of.items() if name not in frozen}
