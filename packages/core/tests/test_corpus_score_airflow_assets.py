"""The Airflow assets corpus's scoring (task 11.3): each unit's lists, read from the linked graph.

The real corpus needs third-party repositories, so it is scored by hand. These tests score the
reader offline, on fixtures/impact-shop with a DAG file of assets and labels written here.
"""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import pytest
from support import IMPACT_SHOP

CORPUS = Path(__file__).resolve().parents[3] / "corpus"
sys.path.insert(0, str(CORPUS))
import score  # noqa: E402

REPO = "example/impact-shop"
RAW = "source.impact_shop.shop.raw_orders"
ORDERS = "model.impact_shop.orders"

DAGS = """\
from airflow.sdk import DAG, Asset
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

with DAG("extract"):
    PythonOperator(task_id="pull", python_callable=print, outlets=[Asset("main_raw.raw_orders")])

with DAG("marts", schedule=[Asset("main_raw.raw_orders")]):
    BashOperator(task_id="build", bash_command="dbt run -s orders", outlets=[Asset("main.orders")])

with DAG("files"):
    BashOperator(task_id="drop", bash_command="echo", outlets=[Asset("s3://bucket/files")])

with DAG("dynamic"):
    BashOperator(task_id="pull", bash_command="dbt run --select orders", outlets=[make_asset()])
"""


@pytest.fixture
def airflow(tmp_path, monkeypatch):
    found = score.tool("airflow")
    targets = tmp_path / "targets.json"
    entry = {"adapter": "duckdb", "database": "impact_shop", "schema": "main"}
    targets.write_text(json.dumps({REPO: {".": entry}}), encoding="utf-8")
    monkeypatch.setattr(found, "ASSET_TARGETS", targets)
    return found


@pytest.fixture
def work(tmp_path):
    """impact-shop checked out as fetch would leave a repository, with only the DAG of assets."""
    target = tmp_path / "work" / "example_impact-shop"
    shutil.copytree(
        IMPACT_SHOP,
        target,
        ignore=shutil.ignore_patterns("dags", "dagster", "variants", "changes", "looker"),
    )
    (target / "dags").mkdir()
    (target / "dags" / "assets.py").write_text(DAGS, encoding="utf-8")
    return tmp_path / "work"


def unit(id: str, line: int, **fields) -> dict:
    kind = id.partition(":")[0]
    return {
        "id": id,
        "unit": kind,
        "file": "dags/assets.py",
        "line": line,
        "writes": [],
        "reads": [],
        "runs": [],
        "expect": "resolved",
        **({"operator": "BashOperator"} if kind == "asset_task" else {}),
        **fields,
    }


def scored(airflow, work: Path, *links: dict) -> tuple[dict[str, dict], dict]:
    label = {
        "repo": REPO,
        "url": "https://example.invalid/impact-shop",
        "sha": "0" * 40,
        "dbt_projects": ["."],
        "links": list(links),
    }
    found = score.evaluate(airflow, "airflow", [label], work)
    (repo,) = found["repos"]
    scan = repo["labelled_folders"]
    return {row["id"]: row for row in scan["rows"]}, scan


PULL = unit("asset_task:extract.pull", 6, operator="PythonOperator", writes=[RAW])
BUILD = unit("asset_task:marts.build", 9, writes=[ORDERS], runs=[ORDERS])
# The schedule's asset names raw_orders' relation, which a seed builds and a source reads: a
# reader of the relation reads the seed, and the task before it loads the source
MARTS = unit("asset_schedule:marts", 8, reads=[RAW, "seed.impact_shop.raw_orders"], runs=[ORDERS])
FILES = unit("asset_task:files.drop", 12, expect="none")
DYNAMIC = unit("asset_task:dynamic.pull", 15, expect="unknown")


def test_each_unit_s_lists_are_read_from_the_graph(airflow, work):
    rows, scan = scored(airflow, work, PULL, BUILD, MARTS, FILES, DYNAMIC)
    assert {i: r["outcome"] for i, r in rows.items()} == {
        PULL["id"]: "correct",
        BUILD["id"]: "correct",
        MARTS["id"]: "correct",
        FILES["id"]: "correct",
        DYNAMIC["id"]: "unknown_legit",
    }
    assert rows[PULL["id"]]["confidence"] == "heuristic"
    assert rows[MARTS["id"]]["operator"] == "(schedule)"
    assert scan["false_positives"] == []
    assert scan["metrics"]["correct"] == 4 and scan["metrics"]["assets"] == 4


def test_each_list_is_compared_with_its_own(airflow, work):
    wrong = {**BUILD, "writes": [], "reads": [ORDERS]}
    rows, _ = scored(airflow, work, wrong)
    row = rows[BUILD["id"]]
    assert (row["outcome"], row["reason"]) == ("miss", "wrong node set")
    assert row["writes"] == {"missing": [], "extra": [ORDERS]}
    assert row["reads"] == {"missing": [ORDERS], "extra": []}
    assert "runs" not in row


def test_a_unit_no_label_names_is_a_false_positive(airflow, work):
    _, scan = scored(airflow, work, BUILD, MARTS)
    assert scan["false_positives"] == [{"unit": PULL["id"], "writes": [RAW]}]


def test_a_unit_that_links_nothing_is_a_miss_or_an_unknown(airflow, work):
    ghost = unit("asset_task:extract.ghost", 30, writes=[RAW])
    guess = {**DYNAMIC, "id": PULL["id"], "line": PULL["line"]}
    silent = {**DYNAMIC, "id": FILES["id"], "line": FILES["line"]}
    rows, _ = scored(airflow, work, ghost, guess, silent)
    assert rows[ghost["id"]]["reason"] == "not found: no link and no unresolved record"
    assert rows[PULL["id"]]["reason"] == "resolved to a guess where only unknown is correct"
    assert rows[FILES["id"]]["reason"] == "silently dropped: no link and no unresolved record"


def test_a_resolved_unit_with_only_an_unknown_says_so(airflow, work):
    wanted = {**DYNAMIC, "expect": "resolved", "writes": [ORDERS]}
    rows, _ = scored(airflow, work, wanted)
    row = rows[DYNAMIC["id"]]
    assert (row["outcome"], row["reason"]) == ("miss", "only an unresolved record")
    assert "make_asset()" in row["detail"]


def test_the_other_corpora_are_scored_as_before(airflow, work):
    """A label with no asset unit takes the dbt command links' path."""
    label = {"links": [{"unit": "task"}]}
    assert not airflow._about_assets(label)
    assert airflow._about_assets({"links": [DYNAMIC]})


def test_a_project_with_no_target_is_refused(airflow, work):
    airflow.ASSET_TARGETS.write_text(json.dumps({}), encoding="utf-8")
    with pytest.raises(SystemExit, match="targets.json has no entry"):
        scored(airflow, work, PULL)


def test_the_dag_files_are_those_the_labels_name(airflow):
    links = [{"file": "a/dags/x.py"}, {"file": "a/dags/y.py"}, {"file": "b/z.py"}]
    assert airflow._unit_folders({"links": links}) == ["a/dags", "b"]


@pytest.mark.parametrize("has_target", [False, True])
def test_the_manifest_is_where_dbt_parse_leaves_it_while_the_scan_runs(
    airflow, tmp_path, has_target
):
    project, manifest = tmp_path / "project", tmp_path / "written.json"
    manifest.write_text("{}", encoding="utf-8")
    (project / "target" if has_target else project).mkdir(parents=True)
    with airflow._parsed(project, manifest):
        assert (project / "target" / "manifest.json").read_text(encoding="utf-8") == "{}"
    assert not (project / "target" / "manifest.json").exists()
    assert (project / "target").is_dir() is has_target


def test_a_committed_manifest_stays(airflow, tmp_path):
    own = tmp_path / "target" / "manifest.json"
    own.parent.mkdir()
    own.write_text("committed", encoding="utf-8")
    with airflow._parsed(tmp_path, tmp_path / "written.json"):
        pass
    assert own.read_text(encoding="utf-8") == "committed"
