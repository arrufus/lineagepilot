"""Scoring the GitHub Actions reader on its held-out corpus (task 10.9):
corpus/github_actions/tool.py, with the shared corpus/dbt_files.py.

The corpus needs third-party repositories, so it is scored by hand, never in CI. These tests
score the reader offline, on fixtures/impact-shop's workflows, with labels written here in the
corpus's format (corpus/github_actions/README.md), against the manifest impact-shop commits and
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

from lineagepilot_core.readers.github_actions import link

CORPUS = Path(__file__).resolve().parents[3] / "corpus"
sys.path.insert(0, str(CORPUS))
import score  # noqa: E402

REPO = "example/impact-shop"
FROM_FILES = {"adapter": "duckdb", "database": "impact_shop", "schema": "main"}
COMMITTED = {"manifest": "target/manifest.json", "catalog": "target/catalog.json"}
FLOWS = ".github/workflows"
NIGHTLY = f"{FLOWS}/nightly.yml"


@pytest.fixture
def actions(tmp_path, monkeypatch):
    found = score.tool("github_actions")
    monkeypatch.setattr(found, "TARGETS", tmp_path / "targets.json")
    use(found, {".": FROM_FILES})
    return found


def use(actions, entries: dict[str, dict]) -> None:
    actions.TARGETS.write_text(json.dumps({REPO: entries}), encoding="utf-8")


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


def line_of(file: str, text: str) -> int:
    """The line of a file's that holds a text, as a label gives it: a step's first or ``run:``."""
    lines = (IMPACT_SHOP / file).read_text(encoding="utf-8").splitlines()
    return next(n for n, line in enumerate(lines, 1) if text in line)


def step(file: str, job: str, n: int, at: str | int, **fields) -> dict:
    return {
        "id": f"step:{file}:{job}:{n}",
        "unit": "step",
        "file": file,
        "line": at if isinstance(at, int) else line_of(file, at),
        "job": job,
        "expect": "resolved",
        "unknown_reason": None,
        "project_path": ".",
        "package": "impact_shop",
        "models": [],
        "other_nodes": [],
        "reason": "written for the test",
        **fields,
    }


def label(*links: dict, projects: tuple[str, ...] = (".",), out_of_scope: tuple = ()) -> dict:
    return {
        "repo": REPO,
        "url": "https://example.invalid/impact-shop",
        "sha": "0" * 40,
        "dbt_projects": list(projects),
        "out_of_scope": [{"file": file, "what": "for the test"} for file in out_of_scope],
        "links": list(links),
    }


EVERYTHING = [
    "broken_report",
    "customer_revenue",
    "metricflow_time_spine",
    "order_counts",
    "orders",
    "revenue_tiers",
    "stg_customers",
    "stg_orders",
]
# ``dbt deps`` builds nothing. The label's line is inside the step, not its first
DEPS = step(NIGHTLY, "build", 1, "dbt deps", expect="none")
STAGING = step(
    NIGHTLY, "build", 2, "Build the staging models", models=["stg_customers", "stg_orders"]
)
ORDERS = step(NIGHTLY, "build", 3, "Build orders", models=["orders", "stg_orders"])
# Steps of a reusable workflow and of a composite action, labelled once where they are written
CALLED = step(f"{FLOWS}/build.yml", "build", 1, "dbt run --select", models=["customer_revenue"])
ACTION = step(".github/actions/dbt/action.yml", "dbt", 1, "dbt build", models=["revenue_tiers"])
CHECKS = step(f"{FLOWS}/checks.yml", "ci", 1, "dbt build", models=EVERYTHING)
REBUILD = step(
    f"{FLOWS}/rebuild.yml", "rebuild", 1, "dbt run", expect="unknown", unknown_reason="an input"
)
EVERY = (DEPS, STAGING, ORDERS, CALLED, ACTION, CHECKS, REBUILD)


def scored(actions, work: Path, *links: dict, **more) -> tuple[list[dict], dict]:
    found = score.evaluate(actions, "github_actions", [label(*links, **more)], work)
    (repo,) = found["repos"]
    scan = repo["default_paths"]
    return scan["rows"], {**scan, "summary": found["summary"]["default_paths"]}


@pytest.mark.parametrize("entry", [FROM_FILES, COMMITTED], ids=["written", "committed"])
def test_a_repository_is_scored_step_by_step(actions, work, entry):
    use(actions, {".": entry})
    rows, found = scored(actions, work, *EVERY)
    outcomes = [row["outcome"] for row in rows]
    assert outcomes == ["correct"] * 6 + ["unknown_legit"], rows
    # env: sets what it selects, so it is as sure as the file
    assert [row["confidence"] for row in rows[1:3]] == ["inferred", "heuristic"]
    assert found["false_positives"] == found["unexpected_unknown_links"] == []
    assert found["metrics"]["miss_rate"] == 0.0
    by_expect = found["summary"]["by_expect"]
    assert {k: v["expected_links"] for k, v in by_expect.items()} == {
        "none": 1,
        "resolved": 5,
        "unknown": 1,
    }


def test_the_wrong_models_are_a_miss_that_says_which(actions, work):
    (row,), _ = scored(actions, work, {**STAGING, "models": ["stg_orders", "orders"]})
    assert (row["outcome"], row["reason"]) == ("miss", "wrong node set")
    assert row["missing"] == ["model.impact_shop.orders"]
    assert row["extra"] == ["model.impact_shop.stg_customers"]


def test_what_no_label_expects_is_a_false_positive(actions, work):
    links = [link for link in EVERY if link not in (CHECKS, REBUILD, STAGING)]
    rows, found = scored(
        actions,
        work,
        *links,
        {**STAGING, "expect": "none"},
        out_of_scope=(f"{FLOWS}/checks.yml",),
    )
    assert rows[-1]["reason"] == "linked where the label expects no link"
    staging, checks = found["false_positives"]
    assert (staging["file"], staging["models"]) == (NIGHTLY, 2)
    assert (checks["why"], checks["in_out_of_scope_file"]) == ("no label expects it", True)
    (rebuild,) = found["unexpected_unknown_links"]
    assert rebuild["file"] == f"{FLOWS}/rebuild.yml" and rebuild["unknowns"]
    assert found["metrics"]["false_positives"] == 2


def test_an_unknown_answers_only_a_label_that_expects_one(actions, work):
    rows, _ = scored(
        actions,
        work,
        {**REBUILD, "expect": "none"},
        {**ORDERS, "expect": "unknown"},
        {**DEPS, "expect": "unknown"},
    )
    assert [row["reason"] for row in rows] == [
        "unknown where the label expects no link",
        "resolved to a guess where only unknown is correct",
        "silently dropped: no link and no unknown",
    ]
    (row,), _ = scored(actions, work, {**REBUILD, "expect": "resolved", "models": ["orders"]})
    assert (row["reason"], row["category"]) == ("unknown", "jinja")


MORE = """
on: push
jobs:
  seeds:
    runs-on: ubuntu-latest
    steps:
      - run: dbt seed
      - run: |
          dbt build --select orders
          ./scripts/run_dbt_again.sh
      - run: dbt test --select orders
  scripts:
    runs-on: ubuntu-latest
    steps:
      - run: ./scripts/nightly.sh
      - run: dbt run --project-dir second
"""
SCRIPTS_ONLY = """
on: push
jobs:
  scripts:
    runs-on: ubuntu-latest
    steps:
      - run: ./scripts/nightly.sh
"""
LONELY = """
on: workflow_call
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: dbt build --select orders
"""


def add(work: Path, name: str, text: str) -> str:
    file = f"{FLOWS}/{name}"
    path = work / "example_impact-shop" / file
    path.write_text(text.lstrip("\n"), encoding="utf-8")
    return file


def test_a_step_the_reader_says_nothing_of_is_a_miss_with_why(actions, work):
    more, lonely = add(work, "more.yml", MORE), add(work, "lonely.yml", LONELY)
    broken = add(work, "broken.yml", "on: push\njobs: {a: [dbt\n")
    rows, found = scored(
        actions,
        work,
        step(more, "scripts", 1, 14, models=["orders"]),
        step(lonely, "build", 1, 6, models=["orders"]),
        step(broken, "a", 1, 2, models=["orders"]),
        step(f"{FLOWS}/gone.yml", "a", 1, 5, models=["orders"]),
        {**DEPS, "expect": "resolved", "models": ["orders"]},
        step(f"{FLOWS}/gone.yml", "a", 2, 9, expect="none"),
        step(broken, "a", 2, 2, expect="unknown"),
    )
    assert [row.get("reason", row["outcome"]) for row in rows] == [
        "its job runs a script that is not read: counted only",
        "nothing here calls its workflow: only in the read's problems",
        "only an unknown about its file",
        "not found: no link and no unknown",
        "its commands were read, and link to nothing",
        "correct",
        "unknown_legit",
    ]
    assert found["metrics"]["jobs_only_counted"] >= 1


@pytest.mark.parametrize("counts", [True, False])
def test_a_script_is_called_counted_only_when_the_status_counts_it(
    actions, work, monkeypatch, counts
):
    """The reader that was frozen counted only the jobs of the workflows that run dbt somewhere."""
    if not counts:
        link_all = link.link_github_actions

        def linked(graph, scan):
            kept = [w for w in scan["workflows"] if any(j["dbt"] for j in w["jobs"])]
            link_all(graph, {**scan, "workflows": kept})

        monkeypatch.setattr(link, "link_github_actions", linked)
    _, before = scored(actions, work, *EVERY)
    only = add(work, "only.yml", SCRIPTS_ONLY)
    silent = (
        "its job runs a script that is not read, and nothing says so: its workflow is left out, "
        "as it runs no dbt"
    )
    why = "its job runs a script that is not read: counted only" if counts else silent
    for wanted in ({"models": ["orders"]}, {"expect": "unknown"}):
        (row,), found = scored(actions, work, step(only, "scripts", 1, 6, **wanted))
        assert (row["outcome"], row["reason"]) == ("miss", why)
    names = ("jobs_only_counted", "jobs_not_read_and_left_out")
    was, now = ([f["metrics"][name] for name in names] for f in (before, found))
    assert now == [was[0] + counts, was[1] + (not counts)]


def test_seeds_are_scored_apart_unless_a_step_only_seeds(actions, work):
    """And an unknown beside the label's own nodes is said, without making them wrong."""
    more = add(work, "more.yml", MORE)
    seeds = step(more, "seeds", 1, 6, other_nodes=["seed.nothing_here"])
    built = step(more, "seeds", 2, 7, models=["orders"], other_nodes=["snapshot.gone"])
    tested = step(more, "seeds", 3, 10, models=["orders"])
    rows, found = scored(actions, work, seeds, built, tested)
    assert rows[0]["outcome"] == "miss" and rows[0]["other_nodes_match"] is False
    assert rows[1]["outcome"] == "correct" and "script" in rows[1]["also_unknown"]
    assert rows[1]["other_nodes_diff"]["missing"] == ["snapshot.impact_shop.gone"]
    # dbt test is linked to the tested nodes it selects
    assert rows[2]["outcome"] == "correct", rows[2]
    assert found["metrics"]["other_nodes_wrong"] == 2


def test_the_reads_of_each_dbt_project_are_pooled(actions, work):
    more = add(work, "more.yml", MORE)
    second = work / "example_impact-shop" / "second"
    (second / "models").mkdir(parents=True)
    (second / "dbt_project.yml").write_text("name: second\n", encoding="utf-8")
    (second / "models" / "only_here.sql").write_text("select 1", encoding="utf-8")
    use(actions, {".": FROM_FILES, "second": FROM_FILES})
    part = {"project_path": "second", "package": "second", "models": ["only_here"]}
    here = step(more, "scripts", 2, 15, **part)
    several = {**here, "project_path": None, "package": None, "models": [], "projects": [part]}
    rows, _ = scored(actions, work, here, projects=(".", "second"))
    assert rows[0]["outcome"] == "correct", rows
    rows, _ = scored(actions, work, several, projects=(".", "second"))
    assert rows[0]["outcome"] == "correct", rows
    rows, _ = scored(actions, work, {**here, "project_path": "."}, projects=(".", "second"))
    assert rows[0]["reason"] == "wrong project"
    # Under "projects" the path is the package's own folder, which is not where dbt runs
    installed = {**several, "projects": [{**part, "project_path": "packages/second"}]}
    rows, _ = scored(actions, work, installed, projects=(".", "second"))
    assert rows[0]["outcome"] == "correct", rows


def test_a_line_s_step_is_the_smallest_that_holds_it(actions, tmp_path):
    (tmp_path / "flow.yml").write_text(
        "jobs:\n  a:\n    steps:\n      - name: one\n        run: |\n          dbt run\n"
        "      # between\n      - parallel:\n          - run: dbt seed\n"
        "          - run: dbt test\n  b:\n    steps: [{run: dbt build}]\n  c: {}\n",
        encoding="utf-8",
    )
    places = actions.Places(tmp_path)
    found = {line: places.step("flow.yml", line)[1] for line in range(1, 14)}
    assert found == {
        1: 1, 2: 2, 3: 3, 4: 4, 5: 4, 6: 4, 7: 4, 8: 8, 9: 9, 10: 10, 11: 11, 12: 12, 13: 13,
    }  # fmt: skip
    (tmp_path / "broken.yml").write_text("jobs: [", encoding="utf-8")
    assert places.step("broken.yml", 3) == ("broken.yml", 3)
    assert places.step("missing.yml", 3) == ("missing.yml", 3)


def test_the_github_actions_reader_s_hash_covers_it_and_what_it_leans_on(actions):
    files = {p.relative_to(score.CORE).as_posix() for p in score.hash_files(actions)}
    assert {
        "readers/github_actions/steps.py",
        "readers/github_actions/workflows.py",
        "readers/github_actions/link.py",
        "readers/common/dbt_commands.py",
        "readers/common/selector.py",
        "readers/common/shell.py",
        "parsers/safe_yaml.py",
    } <= files
    assert not any(f.startswith(("readers/databricks/", "readers/dagster/")) for f in files)


def test_the_frozen_hash_is_the_one_tool_py_records(actions):
    """The reader scored is the reader frozen: a change to it after the freeze shows here, and
    needs a new freeze and a new run, not an edit of the old one's result."""
    recorded = re.search(r"reader_sha256 ([0-9a-f]{64})", actions.__doc__ or "")
    assert recorded is not None
    results = CORPUS / "github_actions" / "results"
    of = {
        result.name: json.loads(result.read_text(encoding="utf-8"))["reader_sha256"]
        for result in results.glob("*.json")
    }
    # Those named for what came after the freeze are a changed reader's, on seen repositories
    frozen = {name: sha for name, sha in of.items() if not name.startswith("after-")}
    assert {"first.json", "rescored.json"} <= set(frozen)
    assert set(frozen.values()) == {recorded.group(1)}
    assert recorded.group(1) not in {sha for name, sha in of.items() if name not in frozen}
