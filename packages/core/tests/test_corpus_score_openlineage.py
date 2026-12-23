"""Scoring the OpenLineage reader on its held-out corpus (task 11.7): corpus/openlineage/tool.py,
with the shared corpus/dbt_files.py.

The corpus needs third-party repositories, so it is scored by hand, never in CI. These tests
score the reader offline, on fixtures/impact-shop's OpenLineage files and DAGs with more event
files written here, and labels written here in the corpus's format (corpus/openlineage/README.md),
against a manifest written from impact-shop's files.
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
TARGET = {
    "adapter": "duckdb",
    "database": "impact_shop",
    "schema": "main",
    "schema_rule": "default",
}
PG = "postgres://warehouse:5432"
RAW_ORDERS = "source.impact_shop.shop.raw_orders"
RAW_CUSTOMERS = "source.impact_shop.shop.raw_customers"
ORDERS = "model.impact_shop.orders"
STG_ORDERS = "model.impact_shop.stg_orders"
REVENUE = "model.impact_shop.customer_revenue"
RUN_EVENT = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
JOB_TYPE = "https://openlineage.io/spec/facets/2-0-4/JobTypeJobFacet.json#/$defs/JobTypeJobFacet"
IGNORED = ("variants", "changes", "looker", "dagster", "powerbi", "lightdash", "meltano", "target")


def event(
    namespace: str,
    name: str,
    inputs: tuple = (),
    outputs: tuple = (),
    integration: str | None = None,
) -> dict:
    job: dict = {"namespace": namespace, "name": name}
    if integration is not None:
        facet = {"_producer": "x", "_schemaURL": JOB_TYPE, "integration": integration}
        job["facets"] = {"jobType": {**facet, "processingType": "BATCH", "jobType": "JOB"}}
    return {
        "eventType": "COMPLETE",
        "eventTime": "2026-12-21T06:00:00.000Z",
        "producer": "https://example.invalid/tests",
        "schemaURL": RUN_EVENT,
        "run": {"runId": "0b9ca39a-6b3e-4f1c-9c2b-6d1f0c2a9a01"},
        "job": job,
        "inputs": [dataset(*d) for d in inputs],
        "outputs": [dataset(*d) for d in outputs],
    }


def dataset(namespace: str, name: str | None = None) -> dict:
    return {"namespace": namespace} if name is None else {"namespace": namespace, "name": name}


def lines(*events: dict) -> str:
    return "".join(json.dumps(e) + "\n" for e in events)


# The event files written beside impact-shop's own, each with the jobs the tests label
FILES = {
    # dbt-ol's own job for a model: counted, not read (D-ai)
    "openlineage/dbt.jsonl": lines(
        event(
            "dbt",
            "impact_shop.orders",
            inputs=((PG, "impact_shop.main.stg_orders"),),
            outputs=((PG, "impact_shop.main.orders"),),
            integration="DBT",
        )
    ),
    "openlineage/other.jsonl": lines(
        # DuckDB's namespace names no table
        event(
            "duckdb", "copy_orders", inputs=(("duckdb://shop.duckdb", "impact_shop.main.orders"),)
        ),
        # Only files' paths
        event("files", "drop", outputs=(("s3://bucket", "drops/orders.csv"),)),
        # An output into a model's table is D-u's unknown, and nothing else
        event("custom", "refresh_orders", outputs=((PG, "impact_shop.main.orders"),)),
        # A model of its own: what it reads, and an output into the table dbt builds for it
        event(
            "custom",
            "model.impact_shop.customer_revenue",
            inputs=((PG, "impact_shop.main.orders"),),
            outputs=((PG, "impact_shop.main.customer_revenue"),),
        ),
        # A dataset with no name, and no other: an unknown with no pipeline in the graph
        event("broken", "nameless", outputs=((PG,),)),
    ),
    # Not a file the reader reads: neither named as one nor in a folder named openlineage
    "logs/run.json": json.dumps(event("jobs", "report", inputs=((PG, "impact_shop.main.orders"),))),
    # Named as one, with no OpenLineage schemaURL: not read, and the read says so
    "exports/refused.openlineage.json": json.dumps({"job": {"namespace": "x", "name": "refused"}}),
    # In a folder named openlineage, with no schemaURL: passed over without a word
    "openlineage/graph.json": json.dumps({"nodes": [], "job": {"namespace": "x", "name": "g"}}),
    # A file whose second line is not JSON: an unknown about the file
    "openlineage/torn.jsonl": lines(event("torn", "first")) + "{not json\n",
}


@pytest.fixture
def openlineage(tmp_path, monkeypatch):
    found = score.tool("openlineage")
    targets = tmp_path / "targets.json"
    targets.write_text(json.dumps({REPO: {".": TARGET}}), encoding="utf-8")
    monkeypatch.setattr(found, "TARGETS", targets)
    return found


def checkout(folder: Path) -> None:
    shutil.copytree(IMPACT_SHOP, folder, ignore=shutil.ignore_patterns(*IGNORED))


@pytest.fixture
def work(tmp_path):
    """impact-shop checked out as fetch would leave a repository, with the files above."""
    target = tmp_path / "work" / "example_impact-shop"
    checkout(target)
    for name, text in FILES.items():
        (target / name).parent.mkdir(parents=True, exist_ok=True)
        (target / name).write_text(text, encoding="utf-8")
    return tmp_path / "work"


def job(namespace: str, name: str, file: str, **fields) -> dict:
    return {
        "id": f"ol_job:{namespace}/{name}",
        "unit": "ol_job",
        "file": file,
        "line": 1,
        "namespace": namespace,
        "name": name,
        "event_files": [{"file": file, "kind": "hand-written fixture"}],
        "project_path": ".",
        "package": "impact_shop",
        "reads": [],
        "writes": [],
        "same_as": None,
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
        "links": list(links),
    }


def scored(openlineage, work: Path, *links: dict, **more) -> tuple[dict[str, dict], dict]:
    found = score.evaluate(openlineage, "openlineage", [label(*links, **more)], work)
    (repo,) = found["repos"]
    result = repo["default_paths"]
    return {row["id"]: row for row in result["rows"]}, result


INGEST = "openlineage/ingest.jsonl"
OTHER = "openlineage/other.jsonl"
# impact-shop's Airflow job, whose task the Airflow reader has (D-ai), loads raw_orders
LOAD = job("default", "ingest.load_orders", INGEST, writes=[RAW_ORDERS])
# impact-shop's job of its own, reading the orders model
EXPORT = job("finance", "export_orders", "exports/orders.openlineage.json", reads=[ORDERS])
DAG = job("default", "ingest", INGEST, expect="none")
SPARK = "openlineage/spark.jsonl"
SPARK_LOAD = "customer_load.execute_insert_into_hadoop_fs_relation_command"


def test_a_job_is_correct_when_its_lists_are_the_label_s(openlineage, work):
    rows, result = scored(openlineage, work, LOAD, EXPORT, DAG)
    assert {i: r["outcome"] for i, r in rows.items()} == {
        LOAD["id"]: "correct",
        EXPORT["id"]: "correct",
        DAG["id"]: "correct",
    }
    assert rows[EXPORT["id"]]["confidence"] == "declared"  # a job event declares it
    assert rows[LOAD["id"]]["confidence"] == "observed"
    assert result["metrics"]["correct"] == 3
    assert result["metrics"]["dbt_jobs_counted"] == 1


def test_an_airflow_job_is_scored_on_the_airflow_reader_s_task(openlineage, work):
    """D-ai: both readers are linked, as the extension runs them, so the job's edges are on the
    Airflow reader's task; with no DAG folder that finds it, the job is a task of its own, with the
    same lists."""
    rows, _ = scored(openlineage, work, LOAD)
    assert rows[LOAD["id"]]["on_airflow_task"] is True
    root = work / "example_impact-shop"
    scan = openlineage._scan(root, label(LOAD), ["."], ["nowhere"])
    result = openlineage.score(label(LOAD), scan)
    (row,) = result["rows"]
    assert row["outcome"] == "correct" and "on_airflow_task" not in row
    state = scan["records"][("default", "ingest.load_orders")]["projects"]["."]
    assert state["on_airflow_task"] is False and state["in_graph"] is True


def test_each_miss_has_the_reader_s_reason(openlineage, work):
    links = {
        "dbt": job("dbt", "impact_shop.orders", "openlineage/dbt.jsonl", reads=[STG_ORDERS]),
        "duckdb": job("duckdb", "copy_orders", OTHER, reads=[ORDERS]),
        "files": job("files", "drop", OTHER, writes=[RAW_ORDERS]),
        "refresh": job("custom", "refresh_orders", OTHER, writes=[ORDERS]),
        "model": job(
            "custom",
            "model.impact_shop.customer_revenue",
            OTHER,
            reads=[ORDERS],
            writes=[REVENUE],
            same_as=REVENUE,
        ),
        "opaque": job("broken", "nameless", OTHER, writes=[RAW_ORDERS]),
        "nowhere": job("jobs", "report", "logs/run.json", reads=[ORDERS]),
        "refused": job("x", "refused", "exports/refused.openlineage.json", reads=[ORDERS]),
        "passed": job("x", "g", "openlineage/graph.json", reads=[ORDERS]),
        "torn": job("torn", "second", "openlineage/torn.jsonl", reads=[ORDERS]),
        "no_task": {**DAG, "expect": "resolved", "reads": [ORDERS]},
        "wrong": {**EXPORT, "reads": [STG_ORDERS]},
        "same_as": {**EXPORT, "id": "same", "same_as": ORDERS},
    }
    rows, result = scored(openlineage, work, *links.values())
    reasons = {name: rows[entry["id"]]["reason"] for name, entry in links.items()}
    assert reasons == {
        "dbt": "a job of OpenLineage's dbt integration: counted, not read (D-ai)",
        "duckdb": "unlinked: a namespace that names no table dbt reads (duckdb)",
        "files": "unlinked: a file's path, with no symlink to a table",
        "refresh": "unknown: table dbt builds",
        "model": "unknown: table dbt builds",
        "opaque": openlineage.OPAQUE,
        "nowhere": openlineage.NOT_CANDIDATE,
        "refused": "not read: its files are not read, as the read's problems say",
        "passed": "not read: its files are not read, and the read says nothing of them",
        "torn": "only an unknown about its file",
        "no_task": "no task: its events name no inputs or outputs",
        "wrong": "wrong node set",
        "same_as": "same_as: the graph has no link for the dbt node a job is",
    }
    assert {r["outcome"] for r in rows.values()} == {"miss"}
    assert "no OpenLineage schemaURL" in rows[links["refused"]["id"]]["detail"]
    assert "not JSON" in rows[links["torn"]["id"]]["detail"]
    assert rows[links["model"]["id"]]["wrong"] == {
        "writes": {"missing": [REVENUE], "extra": []},
        "same_as": {"missing": [REVENUE], "extra": []},
    }
    assert rows[links["wrong"]["id"]]["wrong"] == {
        "reads": {"missing": [STG_ORDERS], "extra": [ORDERS]}
    }
    pooled = score.pooled([result], openlineage.GROUP)
    assert pooled["by_kind"]["hand-written fixture"]["misses"] == len(links)


def test_a_link_no_label_expects_is_a_false_positive(openlineage, work):
    spark = job("spark", SPARK_LOAD, SPARK, expect="none")
    rows, result = scored(openlineage, work, LOAD, {**EXPORT, "expect": "none", "reads": []}, spark)
    assert rows[EXPORT["id"]]["reason"] == "linked where the label expects no link"
    # spark's job loads raw_customers through its output's symlink: a link where none is expected
    assert rows[spark["id"]]["got"] == {"writes": [RAW_CUSTOMERS]}
    by_unit = {f["unit"]: f for f in result["false_positives"]}
    assert by_unit[EXPORT["id"]]["why"] == "the label expects no link"
    assert by_unit[EXPORT["id"]]["reads"] == [ORDERS]
    # The job of its own no label names reads orders
    model = "ol_job:custom/model.impact_shop.customer_revenue"
    assert by_unit[model] == {
        "unit": model,
        "file": OTHER,
        "projects": ["."],
        "reads": [ORDERS],
        "confidence": "observed",
        "unknowns": by_unit[model]["unknowns"],
        "why": "no label expects it",
    }
    assert set(by_unit) == {EXPORT["id"], spark["id"], model}
    # A job no label names with only an unknown: refresh_orders writes over orders
    (unexpected,) = result["unexpected_unknown_links"]
    assert unexpected["unit"] == "ol_job:custom/refresh_orders"
    assert result["metrics"]["false_positives"] == 3


def test_a_job_not_linked_where_none_is_expected_is_correct(openlineage, work):
    none = {"expect": "none", "reads": [], "writes": []}
    links = [
        job("dbt", "impact_shop.orders", "openlineage/dbt.jsonl", **none),
        job("duckdb", "copy_orders", OTHER, **none),
        job("jobs", "report", "logs/run.json", **none),
        job("spark", "customer_load", SPARK, **none),
    ]
    rows, result = scored(openlineage, work, *links)
    assert {r["outcome"] for r in rows.values()} == {"correct"}
    assert result["metrics"]["miss_rate"] == 0.0
    refresh = job("custom", "refresh_orders", OTHER, **none)
    rows, _ = scored(openlineage, work, refresh)
    assert rows[refresh["id"]]["reason"] == "unknown where the label expects no link"


def test_a_label_marked_unsure_is_counted_apart(openlineage, work):
    unsure = {**EXPORT, "reads": [STG_ORDERS], "notes": "UNSURE: which model it reads"}
    rows, result = scored(openlineage, work, unsure, LOAD)
    assert rows[EXPORT["id"]]["unsure"] is True and rows[LOAD["id"]]["unsure"] is False
    pooled = score.pooled([result], openlineage.GROUP)
    assert pooled["misses"] == 1 and pooled["without_unsure_labels"]["misses"] == 0


def test_an_unknown_is_expected_only_where_the_reader_says_one(openlineage, work):
    unknown = {"expect": "unknown", "unknown_reason": "written for the test"}
    links = {
        "unknown": job("custom", "refresh_orders", OTHER, **unknown),
        "file": job("torn", "second", "openlineage/torn.jsonl", **unknown),
        "guess": {**EXPORT, **unknown},
        "silent": job("files", "drop", OTHER, **unknown),
    }
    rows, _ = scored(openlineage, work, *links.values())
    got = {
        name: (rows[e["id"]]["outcome"], rows[e["id"]].get("reason")) for name, e in links.items()
    }
    assert got == {
        "unknown": ("unknown_legit", None),
        "file": ("unknown_legit", None),
        "guess": ("miss", "resolved to a guess where only unknown is correct"),
        "silent": ("miss", "silently dropped: no link and no unknown"),
    }


@pytest.fixture
def twins(tmp_path, openlineage):
    """Two dbt projects of one name, so of the same unique IDs, and one folder of events."""
    root = tmp_path / "twins" / "example_impact-shop"
    for project in ("a", "b"):
        checkout(root / project)
        shutil.rmtree(root / project / "openlineage")
        shutil.rmtree(root / project / "exports")
    (root / "openlineage").mkdir()
    export = event("finance", "export_orders", inputs=((PG, "impact_shop.main.orders"),))
    (root / "openlineage" / "export.jsonl").write_text(lines(export), encoding="utf-8")
    entries = {project: TARGET for project in ("a", "b")}
    openlineage.TARGETS.write_text(json.dumps({REPO: entries}), encoding="utf-8")
    return tmp_path / "twins"


def test_two_projects_with_the_same_ids_are_kept_apart(openlineage, twins):
    """The label's project is scored in its own graph; the same link in the other is a false
    positive, as no label expects it."""
    export = {**EXPORT, "file": "openlineage/export.jsonl", "project_path": "a"}
    export["event_files"] = [{"file": export["file"], "kind": "run output"}]
    rows, result = scored(openlineage, twins, export, projects=("a", "b"))
    row = rows[EXPORT["id"]]
    assert row["outcome"] == "correct" and row["also_linked_in"] == ["b"]
    (false_positive,) = result["false_positives"]
    assert false_positive["projects"] == ["b"]
    assert false_positive["why"] == "linked in a dbt project the label does not name"
    rows, _ = scored(openlineage, twins, {**export, "project_path": "c"}, projects=("a", "b"))
    assert rows[EXPORT["id"]]["reason"] == "its project_path names no dbt project of its label's"
    # In another database, b has no relation the job names: linked only in the project the label
    # does not name
    other = {"a": TARGET, "b": {**TARGET, "database": "elsewhere"}}
    openlineage.TARGETS.write_text(json.dumps({REPO: other}), encoding="utf-8")
    rows, _ = scored(openlineage, twins, {**export, "project_path": "b"}, projects=("a", "b"))
    row = rows[EXPORT["id"]]
    assert (row["reason"], row["also_linked_in"]) == (
        "linked only in a dbt project the label does not name",
        ["a"],
    )


def test_a_project_with_no_target_is_refused(openlineage, work):
    openlineage.TARGETS.write_text(json.dumps({}), encoding="utf-8")
    with pytest.raises(SystemExit, match="targets.json has no entry"):
        scored(openlineage, work, LOAD)


def test_the_unit_s_task_is_the_linker_s(openlineage):
    record = {"namespace": "default", "name": "ingest.load_orders", "root": ["default", "ingest"]}
    assert openlineage.task_id(record) == "openlineage:default/ingest.load_orders"
    alone = {"namespace": "spark", "name": "load", "root": None}
    assert openlineage.task_id(alone) == "openlineage:spark/load.load"
    other = {"namespace": "a/b", "name": "x", "root": ["root", "job"]}
    assert openlineage.task_id(other) == "openlineage:root/job.a%2Fb/x"


def test_the_corpus_has_what_the_scorer_needs(openlineage):
    assert set(openlineage.SCANS) == {"default_paths"} and openlineage.GROUP == "kind"
    assert openlineage.HASH_FILES[0] == "readers/openlineage/*.py"
