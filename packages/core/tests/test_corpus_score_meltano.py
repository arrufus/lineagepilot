"""Scoring the Meltano reader on its held-out corpus (task 11.7): corpus/meltano/tool.py, with the
shared corpus/dbt_files.py.

The corpus needs third-party repositories, so it is scored by hand, never in CI. These tests
score the reader offline, on fixtures/impact-shop's Meltano project and others written here, with
labels written here in the corpus's format (corpus/meltano/README.md), against a manifest written
from impact-shop's files.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from meltano_support import write
from support import copy_impact_shop

CORPUS = Path(__file__).resolve().parents[3] / "corpus"
sys.path.insert(0, str(CORPUS))
import score  # noqa: E402

REPO = "example/impact-shop"
FROM_FILES = {"adapter": "duckdb", "database": "impact_shop", "schema": "main"}
PROJECT = "meltano/meltano.yml"
SOURCE = "source.impact_shop.shop"
RAW_ORDERS, RAW_CUSTOMERS = f"{SOURCE}.raw_orders", f"{SOURCE}.raw_customers"
SEEDS = ["seed.impact_shop.raw_customers", "seed.impact_shop.raw_orders"]
MODELS = [
    f"model.impact_shop.{name}"
    for name in (
        "broken_report",
        "customer_revenue",
        "metricflow_time_spine",
        "order_counts",
        "orders",
        "revenue_tiers",
        "stg_customers",
        "stg_orders",
    )
]
DAILY = "meltano:meltano/job/daily"


@pytest.fixture
def meltano(tmp_path, monkeypatch):
    found = score.tool("meltano")
    targets = tmp_path / "targets.json"
    targets.write_text(json.dumps({REPO: {".": FROM_FILES}}), encoding="utf-8")
    monkeypatch.setattr(found, "TARGETS", targets)
    return found


@pytest.fixture
def work(tmp_path):
    """impact-shop checked out as fetch would leave a repository, with its Meltano project."""
    copy_impact_shop(tmp_path / "work" / "example_impact-shop", meltano=True)
    return tmp_path / "work"


def shop(work: Path) -> Path:
    return work / "example_impact-shop"


def project(work: Path, text: str, valid: bool = True) -> None:
    """impact-shop's ``meltano.yml``, as written here."""
    write(shop(work), {PROJECT: text}, valid=valid)


def stream(name: str, loader: str = "target-duckdb", **fields) -> dict:
    return {
        "id": f"meltano_stream:tap-csv.{name}@{loader}",
        "unit": "meltano_stream",
        "meltano_project": PROJECT,
        "file": PROJECT,
        "line": 14,
        "extractor": "tap-csv",
        "loader": loader,
        "stream": name,
        "table": f"main_raw.{name}",
        "writes": [f"{SOURCE}.{name}"],
        "reads": [],
        "expect": "resolved",
        "unknown_reason": None,
        "notes": "written for the test",
        **fields,
    }


def run(command: str, plugin: str = "dbt-duckdb", job: str | None = "daily", **fields) -> dict:
    return {
        "id": f"meltano_dbt:{job}.{plugin}:{command}",
        "unit": "meltano_dbt_run",
        "meltano_project": PROJECT,
        "file": PROJECT,
        "line": 47,
        "job": job,
        "task_index": 1,
        "schedules": [],
        "task_as_written": f"{plugin}:{command}",
        "plugin": plugin,
        "plugin_type": "utilities",
        "command": command,
        "dbt_command": f"dbt {command}",
        "project_path": ".",
        "package": "impact_shop",
        "runs": [],
        "reads": [],
        "writes": [],
        "expect": "resolved",
        "unknown_reason": None,
        "notes": "written for the test",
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


ORDERS = stream("raw_orders")
CUSTOMERS = stream("raw_customers")
# dbt build runs every model and seed; the seeds build the tables the shop's sources read
BUILD = run("build", runs=[*MODELS, *SEEDS], writes=[RAW_CUSTOMERS, RAW_ORDERS])


def scored(meltano, work: Path, *links: dict, **more) -> tuple[dict[str, dict], dict]:
    found = score.evaluate(meltano, "meltano", [label(*links, **more)], work)
    (repo,) = found["repos"]
    scan = repo["default_paths"]
    return {row["id"]: row for row in scan["rows"]}, {
        **scan,
        "summary": found["summary"]["default_paths"],
    }


def test_a_repository_is_scored_unit_by_unit(meltano, work):
    rows, found = scored(meltano, work, ORDERS, CUSTOMERS, BUILD)
    assert {i: r["outcome"] for i, r in rows.items()} == dict.fromkeys(rows, "correct")
    assert rows[ORDERS["id"]]["confidence"] == "inferred"
    assert rows[BUILD["id"]]["other_nodes_match"] is True
    assert found["false_positives"] == found["unexpected_unknown_links"] == []
    assert found["metrics"]["miss_rate"] == 0.0
    assert found["metrics"]["tasks_read"] == 2
    assert found["summary"]["by_unit"]["meltano_stream"]["correct"] == 2


def test_each_list_is_compared_with_its_own(meltano, work):
    """A model too few, or a source a seed writes left out, is a miss; a seed only is reported."""
    rows, _ = scored(
        meltano,
        work,
        {**ORDERS, "writes": [RAW_CUSTOMERS]},
        {**BUILD, "runs": MODELS[1:], "writes": [RAW_ORDERS]},
    )
    assert rows[ORDERS["id"]]["reason"] == "wrong node set"
    assert rows[ORDERS["id"]]["wrong"] == {
        "writes": {"missing": [RAW_CUSTOMERS], "extra": [RAW_ORDERS]}
    }
    row = rows[BUILD["id"]]
    assert row["wrong"] == {
        "runs": {"missing": [], "extra": [MODELS[0]]},
        "writes": {"missing": [], "extra": [RAW_CUSTOMERS]},
    }
    assert row["other_nodes_diff"] == {"runs": {"missing": [], "extra": SEEDS}}
    rows, _ = scored(meltano, work, {**BUILD, "runs": MODELS})
    assert rows[BUILD["id"]]["outcome"] == "correct"
    assert rows[BUILD["id"]]["other_nodes_match"] is False


def test_a_link_no_label_expects_is_a_false_positive(meltano, work):
    _, found = scored(meltano, work, ORDERS, BUILD)
    assert found["false_positives"] == [
        {
            "id": f"{DAILY}.tap-csv-to-target-duckdb",
            "unit": "meltano_stream",
            "stream": "raw_customers",
            "file": PROJECT,
            "line": 46,
            "projects": ["."],
            "links": {"writes": [RAW_CUSTOMERS]},
            "confidence": "inferred",
            "why": "no label expects it",
        }
    ]


def test_a_link_where_the_label_expects_none_is_a_miss_and_a_false_positive(meltano, work):
    rows, found = scored(meltano, work, ORDERS, BUILD, {**CUSTOMERS, "expect": "none"})
    row = rows[CUSTOMERS["id"]]
    assert (row["outcome"], row["reason"]) == ("miss", "linked where the label expects no link")
    assert row["got"] == {"writes": [RAW_CUSTOMERS]}
    assert [(f["id"], f["why"]) for f in found["false_positives"]] == [
        (CUSTOMERS["id"], "the label expects no link")
    ]


def test_a_unit_the_reader_does_not_find_or_links_to_nothing_is_a_miss(meltano, work):
    payments = stream("raw_payments")
    rows, _ = scored(
        meltano,
        work,
        payments,
        stream("raw_orders", loader="target-ghost"),
        run("run", job="nightly"),
        {**payments, "id": "none", "expect": "none"},
    )
    assert rows[payments["id"]]["reason"] == "linked to nothing, and no unknown"
    assert rows[payments["id"]]["streams_read"] == ["raw_customers", "raw_orders"]
    assert rows["meltano_stream:tap-csv.raw_orders@target-ghost"]["reason"] == (
        "not found: no such task"
    )
    assert rows["meltano_dbt:nightly.dbt-duckdb:run"]["reason"] == "not found: no such task"
    assert rows["none"]["outcome"] == "correct"


WIDE = """
version: 1
default_environment: dev
environments:
  - name: dev
plugins:
  extractors:
    - name: tap-csv
      variant: meltanolabs
      select:
        - raw_orders.*
        - raw_customers.*
  loaders:
    - name: target-duckdb
      variant: meltanolabs
      config:
        default_target_schema: main_raw
    - name: target-postgres
      variant: transferwise
  utilities:
    - name: dbt-duckdb
      variant: jwills
      config:
        project_dir: $MELTANO_PROJECT_ROOT/..
    - name: sqlfluff
      variant: sqlfluff
schedules:
  - name: legacy
    interval: '@daily'
    extractor: tap-csv
    loader: target-duckdb
    transform: run
jobs:
  - name: daily
    tasks:
      - tap-csv target-postgres
      - dbt-duckdb:build
      - sqlfluff:lint
      - dbt-duckdb:deps
"""
POSTGRES = stream("raw_orders", loader="target-postgres")
NAMING = "whose naming of tables is not read"


def test_an_unknown_answers_only_a_label_that_expects_one(meltano, work):
    """target-postgres's naming is not read: its block is an unknown, in the graph as the job
    runs dbt."""
    project(work, WIDE)
    rows, found = scored(meltano, work, POSTGRES, BUILD)
    row = rows[POSTGRES["id"]]
    assert (row["outcome"], row["reason"]) == ("miss", "unknown")
    assert NAMING in row["detail"]
    for expect, outcome in (("unknown", "unknown_legit"), ("none", "miss")):
        rows, _ = scored(meltano, work, {**POSTGRES, "expect": expect, "writes": []}, BUILD)
        assert rows[POSTGRES["id"]]["outcome"] == outcome
    assert rows[POSTGRES["id"]]["reason"] == "unknown where the label expects no link"
    # A block no label names, with only an unknown at it
    _, found = scored(meltano, work, BUILD)
    assert [u["id"] for u in found["unexpected_unknown_links"]] == [
        f"{DAILY}.tap-csv-to-target-postgres"
    ]


def test_a_label_that_expects_an_unknown_and_gets_a_link_or_nothing(meltano, work):
    rows, _ = scored(
        meltano,
        work,
        {**ORDERS, "expect": "unknown", "writes": []},
        {**stream("raw_payments"), "expect": "unknown", "writes": []},
    )
    assert rows[ORDERS["id"]]["reason"] == "resolved to a guess where only unknown is correct"
    assert rows[ORDERS["id"]]["got"] == {"writes": [RAW_ORDERS]}
    assert rows["meltano_stream:tap-csv.raw_payments@target-duckdb"]["reason"] == (
        "silently dropped: no link and no unknown"
    )


def test_a_command_that_is_not_read_or_builds_nothing(meltano, work):
    project(work, WIDE)
    lint = run("lint", plugin="sqlfluff", runs=MODELS)
    deps = run("deps")
    rows, found = scored(meltano, work, BUILD, lint, deps)
    assert rows[lint["id"]]["reason"] == "its command is not read: counted only"
    assert rows[deps["id"]]["outcome"] == "correct"
    assert found["metrics"]["opaque_commands"] == 1


def test_a_legacy_schedule_s_transform_is_its_dbt_run_s_unknown(meltano, work):
    project(work, WIDE)
    transform = {
        **run("run", job=None, runs=MODELS),
        "id": "meltano_dbt:legacy.transform",
        "schedules": ["legacy"],
    }
    rows, _ = scored(meltano, work, ORDERS, CUSTOMERS, transform)
    row = rows[transform["id"]]
    assert (row["outcome"], row["reason"]) == ("miss", "unknown")
    assert "legacy dbt transformer" in row["detail"]
    # The schedule's streams are not its transform's unknown
    assert rows[ORDERS["id"]]["outcome"] == rows[CUSTOMERS["id"]]["outcome"] == "correct"


ALONE = """
version: 1
plugins:
  extractors:
    - name: tap-csv
      variant: meltanolabs
      select:
        - raw_orders.*
  loaders:
    - name: target-postgres
      variant: transferwise
jobs:
  - name: daily
    tasks:
      - tap-csv target-postgres
"""


def test_a_pipeline_the_reader_leaves_out_of_the_graph_is_only_counted(meltano, work):
    project(work, ALONE)
    rows, found = scored(meltano, work, POSTGRES)
    row = rows[POSTGRES["id"]]
    assert row["reason"].startswith("unlinked: ")
    assert NAMING in row["detail"]
    assert found["unexpected_unknown_links"] == []
    assert found["metrics"]["reader_summaries"]["."]["unlinked"] == 1


SEVERAL = """
version: 1
plugins:
  extractors:
    - name: tap-csv
      variant: meltanolabs
      select:
        - {select}
  loaders:
    - name: target-duckdb
      variant: meltanolabs
      config:
        default_target_schema: main_raw
    - name: target-jsonl
      variant: andyh1203
"""


@pytest.mark.parametrize(
    ("select", "reason"),
    [
        ("raw_orders.*", "only an unknown about its pipeline"),
        ("'*.*'", "unlinked: its pipeline touches no dbt node, so what it did not read is only"),
    ],
)
def test_an_extractor_with_several_loaders_and_no_job(meltano, work, select, reason):
    """The pipeline is in the graph when a table it may load is a dbt source's."""
    project(work, SEVERAL.format(select=select))
    rows, _ = scored(meltano, work, ORDERS)
    assert rows[ORDERS["id"]]["reason"].startswith(reason)
    assert "several loaders" in rows[ORDERS["id"]]["detail"]


def test_a_project_file_that_cannot_be_read(meltano, work):
    project(work, "version: 1\nplugins: [\n", valid=False)
    rows, _ = scored(meltano, work, ORDERS)
    assert rows[ORDERS["id"]]["reason"] == "only an unknown about its file"
    assert "cannot be parsed" in rows[ORDERS["id"]]["detail"]


WILDCARD = """
version: 1
plugins:
  extractors:
    - name: tap-csv
      variant: meltanolabs
      select:
        - '*.*'
  loaders:
    - name: target-duckdb
      variant: meltanolabs
      config:
        default_target_schema: main_raw
jobs:
  - name: daily
    tasks:
      - tap-csv target-duckdb
"""


def test_a_wildcard_s_tables_are_the_labelled_streams_and_the_rest_is_every_stream(meltano, work):
    """The reader links a wildcard to every source in its schema (D-ab): a labelled stream takes
    its own table's, and ``*`` the others."""
    project(work, WILDCARD)
    every = stream("*", table="main_raw.*", writes=[RAW_CUSTOMERS])
    rows, found = scored(meltano, work, ORDERS, every)
    assert {i: r["outcome"] for i, r in rows.items()} == dict.fromkeys(rows, "correct")
    assert rows[every["id"]]["confidence"] == "heuristic"
    rows, found = scored(meltano, work, {**every, "writes": [RAW_CUSTOMERS, RAW_ORDERS]})
    assert rows[every["id"]]["outcome"] == "correct"
    _, found = scored(meltano, work, ORDERS)
    assert [f["stream"] for f in found["false_positives"]] == ["* main_raw.raw_customers"]


OTHER = {
    "other/dbt_project.yml": "name: other\nversion: '1.0.0'\nconfig-version: 2\nprofile: other\n",
    "other/models/one.sql": "select 1 as id\n",
}


def test_a_command_is_compared_in_its_own_project_s_graph(meltano, work):
    """In another project's graph the command is the unknown that says it is not that one's."""
    write(shop(work), OTHER)
    entry = {"adapter": "duckdb", "database": "other", "schema": "main"}
    meltano.TARGETS.write_text(json.dumps({REPO: {".": FROM_FILES, "other": entry}}))
    rows, found = scored(meltano, work, ORDERS, CUSTOMERS, BUILD, projects=(".", "other"))
    assert {i: r["outcome"] for i, r in rows.items()} == dict.fromkeys(rows, "correct")
    assert found["false_positives"] == found["unexpected_unknown_links"] == []
    rows, _ = scored(meltano, work, {**BUILD, "project_path": "other"}, projects=(".", "other"))
    row = rows[BUILD["id"]]
    assert (row["reason"], row["got"], row["expected"]) == ("wrong project", ["."], ["other"])


def test_an_unsure_label_is_marked(meltano, work):
    rows, _ = scored(meltano, work, {**ORDERS, "notes": "UNSURE: the stream's table"})
    assert rows[ORDERS["id"]]["unsure"] is True


@pytest.mark.parametrize(
    ("said", "stream", "table", "mine"),
    [
        ("the loader target-x's key is $KEY, which comes from the shell", "a", ["s", "a"], True),
        ("the stream b: no table name", "a", ["s", "a"], False),
        ("the stream a: no table name", "a", ["s", "a"], True),
        ("the table name 's.b' is the end of 2 relations' names, x, y", "a", ["s", "a"], False),
        ("its table, s.a, is the table dbt builds for model.p.a, so", "a", ["s", "a"], True),
        ("its transform is run, which runs Meltano's legacy dbt transformer", "*", [], False),
        ("the stream b: no table name", "*", [], True),
    ],
)
def test_an_unknown_at_a_block_is_each_stream_s_but_those_about_another(
    meltano, said, stream, table, mine
):
    assert meltano._stream_unknown(said, stream, table, "duckdb") is mine
