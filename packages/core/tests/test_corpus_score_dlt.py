"""Scoring the dlt reader on its held-out corpus (task 11.7): corpus/dlt/tool.py, with the shared
corpus/dbt_files.py.

The corpus needs third-party repositories, so it is scored by hand, never in CI. These tests
score the reader offline, on fixtures/impact-shop's dlt pipeline and on pipelines written here,
with labels written here in the corpus's format (corpus/dlt/README.md), against a manifest
written from the project's files.
"""

from __future__ import annotations

import json
import re
import shutil
import sys
from pathlib import Path

import pytest
from support import IMPACT_SHOP

from lineagepilot_core.graph.model import Confidence, EdgeKind, Evidence, Location, Origin
from lineagepilot_core.readers.dlt import link

CORPUS = Path(__file__).resolve().parents[3] / "corpus"
sys.path.insert(0, str(CORPUS))
import score  # noqa: E402

REPO = "example/impact-shop"
FROM_FILES = {"adapter": "duckdb", "database": "impact_shop", "schema": "main"}
SHOP = "load/shop.py"
MORE = "load/more.py"
ORDERS = "source.impact_shop.shop.raw_orders"
CUSTOMERS = "source.impact_shop.shop.raw_customers"
REFUNDS = "source.impact_shop.more.refunds"
SECOND_CUSTOMERS = "source.second.landing.raw_customers"
BUILT = [
    "broken_report",
    "customer_revenue",
    "metricflow_time_spine",
    "order_counts",
    "orders",
    "revenue_tiers",
    "stg_customers",
    "stg_orders",
]
MODELS = [f"model.impact_shop.{name}" for name in BUILT]
SEEDS = ["seed.impact_shop.raw_customers", "seed.impact_shop.raw_orders"]

# Pipelines beside the shop's, one for each thing the reader may say about a table
MORE_PIPELINES = """\
import dlt


@dlt.resource(table_name=lambda item: item["kind"])
def events():
    yield from []


@dlt.resource(name="raw_orders")
def orders_again():
    yield from []


@dlt.resource
def refunds():
    yield from []


files = dlt.pipeline(pipeline_name="files", destination="filesystem", dataset_name="main_raw")
files.run(orders_again())

staging = dlt.pipeline(pipeline_name="staging", destination="duckdb", dataset_name="staging")
staging.run(orders_again())

dynamic = dlt.pipeline(pipeline_name="dynamic", destination="duckdb", dataset_name="main_raw")
dynamic.run([events(), orders_again(), refunds()])

lost = dlt.pipeline(pipeline_name="lost", destination="duckdb", dataset_name="elsewhere")
lost.run(events())

unnamed = dlt.pipeline(pipeline_name=name_of(), destination="duckdb", dataset_name="elsewhere")
unnamed.run(refunds())
"""
# A source whose table is not the one dlt names, and one on dlt's own table
MORE_SOURCES = """\
version: 2

sources:
  - name: more
    schema: main_raw
    tables:
      - name: refunds
        identifier: refunds_v2
      - name: _dlt_loads
"""


@pytest.fixture
def dlt(tmp_path, monkeypatch):
    found = score.tool("dlt")
    targets = tmp_path / "targets.json"
    targets.write_text(json.dumps({REPO: {".": FROM_FILES}}), encoding="utf-8")
    monkeypatch.setattr(found, "TARGETS", targets)
    return found


def use(dlt, **entries: dict) -> None:
    found = {name.replace("root", "."): entry for name, entry in entries.items()}
    dlt.TARGETS.write_text(json.dumps({REPO: found}), encoding="utf-8")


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


def write(work: Path, path: str, text: str) -> None:
    target = work / "example_impact-shop" / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text, encoding="utf-8")


def add_more(work: Path) -> None:
    write(work, MORE, MORE_PIPELINES)
    write(work, "models/staging/more_sources.yml", MORE_SOURCES)


def add_second(work: Path) -> None:
    """A second dbt project, whose source is on the shop's raw_customers table too."""
    project = 'name: second\nversion: "1"\nconfig-version: 2\nprofile: second\n'
    write(work, "second/dbt_project.yml", project)
    sources = "  - name: landing\n    schema: main_raw\n    tables:\n      - name: raw_customers\n"
    write(work, "second/models/sources.yml", f"version: 2\n\nsources:\n{sources}")
    write(work, "second/models/only_here.sql", "select 1 as id\n")


def table(
    pipeline: str,
    dataset: str,
    name: str,
    line: int,
    *,
    file: str = SHOP,
    pipeline_line: int = 23,
    run_line: int = 26,
    **fields,
) -> dict:
    return {
        "id": f"dlt_table:{pipeline}.{dataset}.{name}",
        "unit": "dlt_table",
        "dlt_version": "1.33.0",
        "file": file,
        "line": line,
        "resource": name,
        "resource_kind": "decorator",
        "table_name_as_written": None,
        "table_name": name,
        "pipeline_name": pipeline,
        "pipeline_name_from": "written for the test",
        "dataset_name": dataset,
        "dataset_name_from": "written for the test",
        "destination": "duckdb",
        "destination_from": "written for the test",
        "relation": None,
        "write_disposition": "replace",
        "write_disposition_from": "written for the test",
        "pipeline_file": file,
        "pipeline_line": pipeline_line,
        "run_file": file,
        "run_line": run_line,
        "other_runs": [],
        "writes": [],
        "reads": [],
        "expect": "resolved",
        "unknown_reason": None,
        "notes": "written for the test",
        **fields,
    }


def runner(file: str = SHOP, line: int = 27, **fields) -> dict:
    return {
        "id": f"dlt_dbt:{file}:{line}",
        "unit": "dlt_dbt_run",
        "dlt_version": "1.33.0",
        "file": file,
        "line": line,
        "pipeline_name": "shop",
        "pipeline_file": file,
        "pipeline_line": 23,
        "run_file": file,
        "run_line": line,
        "other_runs": [],
        "runs": [*MODELS, *SEEDS],
        "expect": "resolved",
        "unknown_reason": None,
        "notes": "written for the test",
        **fields,
    }


def label(*links: dict, projects: tuple[str, ...] = (".",), out_of_scope=()) -> dict:
    return {
        "repo": REPO,
        "url": "https://example.invalid/impact-shop",
        "sha": "0" * 40,
        "dbt_projects": list(projects),
        "out_of_scope": list(out_of_scope),
        "links": list(links),
    }


def scored(dlt, work: Path, *links: dict, **more) -> tuple[dict[str, dict], dict]:
    found = score.evaluate(dlt, "dlt", [label(*links, **more)], work)
    (repo,) = found["repos"]
    scan = repo["default_paths"]
    return {row["id"]: row for row in scan["rows"]}, {
        **scan,
        "summary": found["summary"]["default_paths"],
    }


RAW_ORDERS = table("shop", "main_raw", "raw_orders", 8, writes=[ORDERS])
RAW_CUSTOMERS = table("shop", "main_raw", "raw_customers", 13, writes=[CUSTOMERS])
RUN_ALL = runner()
# In load/more.py
OTHER = {"file": MORE}
DYNAMIC = {**OTHER, "pipeline_line": 25, "run_line": 26}
DYNAMIC_ORDERS = table("dynamic", "main_raw", "raw_orders", 9, **DYNAMIC, writes=[ORDERS])
EVENTS = table("dynamic", "main_raw", "*", 4, **DYNAMIC, resource="events", expect="unknown")
REFUND = table("dynamic", "main_raw", "refunds", 14, **DYNAMIC, writes=[REFUNDS])
FILES = table("files", "main_raw", "raw_orders", 9, **OTHER, pipeline_line=19, run_line=20)
STAGING = {**OTHER, "pipeline_line": 22, "run_line": 23}
STAGED = table("staging", "main_raw", "raw_orders", 9, **STAGING, writes=[ORDERS])
LOST = table("lost", "elsewhere", "*", 4, **OTHER, pipeline_line=28, run_line=29, resource="events")
UNNAMED = table("*", "elsewhere", "refunds", 14, **OTHER, pipeline_line=31, run_line=32)


def test_a_repository_is_scored_unit_by_unit(dlt, work):
    rows, found = scored(dlt, work, RAW_ORDERS, RAW_CUSTOMERS, RUN_ALL)
    assert {i: row["outcome"] for i, row in rows.items()} == {
        RAW_ORDERS["id"]: "correct",
        RAW_CUSTOMERS["id"]: "correct",
        RUN_ALL["id"]: "correct",
    }, rows
    assert rows[RAW_ORDERS["id"]]["confidence"] == "inferred"
    assert rows[RUN_ALL["id"]]["other_nodes_match"] is True
    assert found["false_positives"] == found["unexpected_unknown_links"] == []
    assert found["metrics"]["miss_rate"] == 0.0
    assert found["metrics"]["pipelines_read"] == found["metrics"]["pipelines_in_graph"] == 1
    assert found["metrics"]["reader_summary"]["."]["links"] == 12
    assert found["summary"]["by_kind"] == {
        "decorator": {"expected_links": 2, "correct": 2, "misses": 0, "miss_rate": 0.0},
        "dlt_dbt_run": {"expected_links": 1, "correct": 1, "misses": 0, "miss_rate": 0.0},
    }


def test_a_link_no_label_expects_is_a_false_positive(dlt, work):
    _, found = scored(dlt, work, RAW_ORDERS, out_of_scope=[{"file": SHOP, "what": "the test"}])
    assert [(f["id"], f["why"]) for f in found["false_positives"]] == [
        ("dlt_table:shop.main_raw.raw_customers", "no label expects it"),
        (f"dlt_dbt:{SHOP}:27", "no label expects it"),
    ]
    assert found["false_positives"][0]["links"] == {"writes": [CUSTOMERS]}
    assert found["false_positives"][1]["links"]["runs"] == sorted([*MODELS, *SEEDS])
    assert all(f["in_out_of_scope_file"] for f in found["false_positives"])
    assert found["metrics"]["false_positives"] == 2


def test_each_list_is_compared_with_its_own(dlt, work):
    rows, _ = scored(
        dlt,
        work,
        {**RAW_CUSTOMERS, "writes": [ORDERS]},
        {**RUN_ALL, "runs": [*MODELS[1:], "model.impact_shop.nope", *SEEDS]},
        RAW_ORDERS,
    )
    row = rows[RAW_CUSTOMERS["id"]]
    assert (row["outcome"], row["reason"]) == ("miss", "wrong node set")
    assert row["wrong"] == {"writes": {"missing": [ORDERS], "extra": [CUSTOMERS]}}
    assert rows[RUN_ALL["id"]]["wrong"] == {
        "runs": {"missing": ["model.impact_shop.nope"], "extra": [MODELS[0]]}
    }
    # An edge is a table's by the source's name, so another table's link is not counted twice
    assert rows[RAW_ORDERS["id"]]["outcome"] == "correct"


def test_a_resource_s_reads_are_its_consumes_edges(dlt, work, monkeypatch):
    """The reader frozen draws none, but the scorer reads them as the graph would hold them."""
    linked = link.link_dlt

    def reading(graph, scan):
        summary = linked(graph, scan)
        at = Evidence(Origin.DLT_STATIC, Confidence.INFERRED, location=Location(SHOP, 7))
        graph.add_edge(EdgeKind.CONSUMES, "dlt:shop.raw_orders", MODELS[4], at)
        return summary

    monkeypatch.setattr(link, "link_dlt", reading)
    rows, _ = scored(dlt, work, {**RAW_ORDERS, "reads": [MODELS[4]]}, RAW_CUSTOMERS)
    assert rows[RAW_ORDERS["id"]]["outcome"] == "correct"
    assert rows[RAW_CUSTOMERS["id"]]["outcome"] == "correct"
    rows, _ = scored(dlt, work, RAW_ORDERS)
    assert rows[RAW_ORDERS["id"]]["wrong"] == {"reads": {"missing": [], "extra": [MODELS[4]]}}


def test_a_pipeline_is_the_label_s_by_its_name_its_place_or_its_run(dlt, work):
    """A name known only when it runs is the label's ``pipeline_name``, and not the reader's."""
    at_its_place = {**RAW_ORDERS, "pipeline_name": "named_when_it_runs"}
    at_its_run = {**at_its_place, "pipeline_line": 1}
    for found in (at_its_place, at_its_run):
        rows, _ = scored(dlt, work, found)
        assert rows[RAW_ORDERS["id"]]["outcome"] == "correct"
    rows, found = scored(dlt, work, {**at_its_run, "run_line": 2})
    assert rows[RAW_ORDERS["id"]]["reason"] == "not found: no record and no unknown"
    assert "dlt_table:shop.main_raw.raw_orders" in {f["id"] for f in found["false_positives"]}


def test_a_link_where_the_label_expects_none_is_a_miss_and_a_false_positive(dlt, work):
    none = {**RAW_CUSTOMERS, "expect": "none", "writes": []}
    rows, found = scored(dlt, work, RAW_ORDERS, none, RUN_ALL)
    row = rows[RAW_CUSTOMERS["id"]]
    assert (row["outcome"], row["reason"]) == ("miss", "linked where the label expects no link")
    assert row["got"] == {"writes": [CUSTOMERS]}
    assert [(f["id"], f["why"]) for f in found["false_positives"]] == [
        (RAW_CUSTOMERS["id"], "the label expects no link")
    ]


def test_an_unknown_answers_only_a_label_that_expects_one(dlt, work):
    add_more(work)
    rows, found = scored(
        dlt,
        work,
        EVENTS,
        {**RAW_ORDERS, "expect": "unknown", "writes": []},
        {**STAGED, "expect": "unknown", "writes": []},
        {**LOST, "expect": "unknown"},
        {**UNNAMED, "expect": "unknown"},
    )
    assert rows[EVENTS["id"]]["outcome"] == "unknown_legit"
    assert "its table_name is a function" in rows[EVENTS["id"]]["detail"]
    assert {i: row["reason"] for i, row in rows.items() if row["outcome"] == "miss"} == {
        RAW_ORDERS["id"]: "resolved to a guess where only unknown is correct",
        STAGED["id"]: "silently dropped: no link and no unknown",
        # Neither pipeline touches dbt, so neither is in the graph, nor what it did not read; the
        # status counts what a resource did not read, and not what its pipeline did not
        LOST["id"]: "an unknown left out of the graph, and counted: its pipeline touches no dbt",
        UNNAMED["id"]: (
            "an unknown left out of the graph, and not counted: its pipeline touches no dbt"
        ),
    }
    assert "pipeline's name is not known" in rows[UNNAMED["id"]]["detail"]
    assert found["metrics"]["legit_unknowns"] == 1


def test_each_miss_has_the_reason_the_reader_gives(dlt, work):
    add_more(work)
    rows, _ = scored(
        dlt,
        work,
        {**EVENTS, "expect": "resolved", "writes": [ORDERS]},
        {**FILES, "writes": [ORDERS]},
        REFUND,
        {**LOST, "writes": [ORDERS]},
        {**UNNAMED, "table_name": "other", "resource": "other", "line": 99, "writes": [ORDERS]},
        STAGED,
        table("staging", "staging", "renamed", 9, **STAGING, writes=[ORDERS]),
        table("shop", "main_raw", "ghosts", 99, writes=[ORDERS]),
        table("nowhere", "main_raw", "raw_orders", 8, file="load/none.py", writes=[ORDERS]),
    )
    reasons = {i.removeprefix("dlt_table:"): row["reason"] for i, row in rows.items()}
    assert reasons == {
        "dynamic.main_raw.*": "unknown",
        "files.main_raw.raw_orders": "its run loads no table dbt reads",
        "dynamic.main_raw.refunds": "found, and matched to no dbt source",
        "lost.elsewhere.*": (
            "an unknown left out of the graph, and counted: its pipeline touches no dbt"
        ),
        "*.elsewhere.refunds": (
            "an unknown left out of the graph, and not counted: its pipeline touches no dbt"
        ),
        "staging.main_raw.raw_orders": "found in another dataset",
        "staging.staging.renamed": "found with another table name",
        "shop.main_raw.ghosts": (
            "not found: its pipeline is read, and no run of it loads this table"
        ),
        "nowhere.main_raw.raw_orders": "not found: no record and no unknown",
    }
    assert "filesystem" in rows[FILES["id"]]["detail"]
    assert rows["dlt_table:staging.main_raw.raw_orders"]["found"] == [
        {"resource": "raw_orders", "dataset": "staging", "table": "raw_orders", "run": f"{MORE}:23"}
    ]


def test_an_unknown_about_another_table_of_the_run_is_not_this_one_s(dlt, work):
    add_more(work)
    rows, found = scored(
        dlt,
        work,
        {**EVENTS, "expect": "none"},
        {**REFUND, "expect": "none", "writes": []},
        DYNAMIC_ORDERS,
    )
    assert rows[EVENTS["id"]]["reason"] == "unknown where the label expects no link"
    assert rows[REFUND["id"]]["outcome"] == "correct"
    assert "also_unknown" not in rows[REFUND["id"]]
    assert rows[DYNAMIC_ORDERS["id"]]["outcome"] == "correct"
    assert found["unexpected_unknown_links"] == []
    _, found = scored(dlt, work, DYNAMIC_ORDERS)
    assert [u["subject"] for u in found["unexpected_unknown_links"]] == ["dlt:dynamic.events"]


def test_dlt_s_own_tables_are_no_unit_s_and_are_counted(dlt, work):
    add_more(work)
    rows, found = scored(dlt, work, RAW_ORDERS, RAW_CUSTOMERS, RUN_ALL, DYNAMIC_ORDERS)
    assert {row["outcome"] for row in rows.values()} == {"correct"}
    assert found["false_positives"] == []
    assert found["metrics"]["dlt_own_tables_linked"] == 2


def test_a_link_is_read_in_each_dbt_project_s_graph(dlt, work):
    add_second(work)
    use(dlt, root=FROM_FILES, second=FROM_FILES)
    both = {**RAW_CUSTOMERS, "writes": [CUSTOMERS, SECOND_CUSTOMERS]}
    rows, _ = scored(dlt, work, RAW_ORDERS, both, RUN_ALL, projects=(".", "second"))
    assert {row["outcome"] for row in rows.values()} == {"correct"}, rows
    # The runner's project is the shop's: the second project's server says so
    assert "is another one" in rows[RUN_ALL["id"]]["also_unknown"]
    rows, _ = scored(dlt, work, RAW_ORDERS, RAW_CUSTOMERS, RUN_ALL, projects=(".", "second"))
    assert rows[RAW_CUSTOMERS["id"]]["wrong"] == {
        "writes": {"missing": [], "extra": [SECOND_CUSTOMERS]}
    }
    rows, _ = scored(dlt, work, RUN_ALL, projects=("second",))
    assert (rows[RUN_ALL["id"]]["reason"], rows[RUN_ALL["id"]]["outcome"]) == ("unknown", "miss")
    assert "is another one" in rows[RUN_ALL["id"]]["detail"]


def test_a_runner_is_compared_by_what_it_builds(dlt, work):
    write(work, "models/marts/stg_once.sql", "{{ config(materialized='ephemeral') }} select 1\n")
    checks = "import dlt\n\nchecks = dlt.pipeline(pipeline_name='checks', destination='duckdb')\n"
    write(work, "checks/check.py", f"{checks}dlt.dbt.package(checks, '..').test()\n")
    tests = runner("checks/check.py", 4, pipeline_name="checks", pipeline_line=3, runs=[])
    gone = runner("load/gone.py", 5, pipeline_name="gone")
    rows, found = scored(dlt, work, {**RUN_ALL, "runs": MODELS}, tests, gone)
    row = rows[RUN_ALL["id"]]
    assert row["outcome"] == "correct"
    assert row["ephemeral"] == ["model.impact_shop.stg_once"]
    assert (row["other_nodes_match"], row["other_nodes_diff"]) == (
        False,
        {"runs": {"missing": [], "extra": SEEDS}},
    )
    assert found["metrics"]["other_nodes_wrong"] == 1
    # A test builds nothing
    assert rows[tests["id"]]["outcome"] == "correct"
    assert rows[tests["id"]]["only_tested"] == ["model.impact_shop.orders"]
    assert rows[gone["id"]]["reason"] == "not found: no record and no unknown"


def test_a_project_with_no_target_is_refused(dlt, work):
    use(dlt, elsewhere=FROM_FILES)
    with pytest.raises(SystemExit, match="no entry for example/impact-shop"):
        scored(dlt, work, RAW_ORDERS)


def test_the_dlt_reader_s_hash_covers_its_linker_and_what_it_leans_on(dlt):
    files = {p.relative_to(score.CORE).as_posix() for p in score.hash_files(dlt)}
    assert {
        "readers/dlt/link.py",
        "readers/dlt/scan.py",
        "readers/dlt/python.py",
        "readers/common/references.py",
        "readers/common/pipeline_linker.py",
        "parsers/dbt_parser.py",
        "graph/ids.py",
    } <= files


def test_the_frozen_hash_is_the_one_tool_py_records(dlt):
    """The reader scored is the reader frozen: a run of a changed reader shows here, and needs a
    new freeze, not an edit of the old one's result."""
    recorded = re.search(r"reader_sha256 ([0-9a-f]{64})", dlt.__doc__ or "")
    assert recorded is not None
    results = CORPUS / "dlt" / "results"
    of = {
        result.name: json.loads(result.read_text(encoding="utf-8"))["reader_sha256"]
        for result in results.glob("*.json")
    }
    # Those named for what came after the freeze are a changed reader's
    frozen = {name: sha for name, sha in of.items() if not name.startswith("after-")}
    assert set(frozen.values()) <= {recorded.group(1)}
