"""Scoring the Lightdash reader on its held-out corpus (task 9.9): corpus/lightdash/tool.py, with
the shared corpus/bi.py and corpus/dbt_files.py.

The corpus needs third-party repositories, so it is scored by hand, never in CI. These tests
score the reader offline, on fixtures/impact-shop's downloaded chart, and on Lightdash meta added
to a copy of its orders model, with labels written here in the corpus's format
(corpus/lightdash/README.md).
"""

from __future__ import annotations

import json
import re
import shutil
import sys
from pathlib import Path

import pytest
from support import IMPACT_SHOP

CORPUS = Path(__file__).resolve().parents[3] / "corpus"
sys.path.insert(0, str(CORPUS))
import score  # noqa: E402

REPO = "example/impact-shop"
FROM_FILES = {"adapter": "duckdb", "database": "impact_shop", "schema": "main"}
CHART_FILE = "lightdash/charts/revenue-by-customer.yml"
ORDERS_YML = "models/marts/orders.yml"
# Lightdash meta on the orders mart: a metric, an additional dimension and a join
META = """    meta:
      owner: finance-data
      metrics:
        total_revenue:
          type: sum
          sql: ${TABLE}.order_total
      joins:
        - join: customer_revenue
          sql_on: ${orders.customer_id} = ${customer_revenue.customer_id}
    columns:
      - name: order_id
        description: The order's key.
        data_tests:
          - not_null
          - unique
      - name: order_total
        description: The order's total in US dollars.
        meta:
          additional_dimensions:
            big_order:
              type: boolean
              sql: ${TABLE}.order_total > 100
"""


@pytest.fixture
def lightdash(tmp_path, monkeypatch):
    found = score.tool("lightdash")
    targets = tmp_path / "targets.json"
    targets.write_text(json.dumps({REPO: {".": FROM_FILES}}), encoding="utf-8")
    monkeypatch.setattr(found, "TARGETS", targets)
    return found


@pytest.fixture
def work(tmp_path):
    """impact-shop checked out as fetch would leave a repository, with Lightdash meta on its
    orders mart."""
    target = tmp_path / "work" / "example_impact-shop"
    shutil.copytree(
        IMPACT_SHOP,
        target,
        ignore=shutil.ignore_patterns(
            "dags", "dagster", "variants", "changes", "looker", "powerbi", "target"
        ),
    )
    orders = target / ORDERS_YML
    text = orders.read_text(encoding="utf-8")
    start = text.index("    meta:")
    end = text.index("      - name: customer_id")
    orders.write_text(text[:start] + META + text[end:], encoding="utf-8")
    return tmp_path / "work"


def link(id: str, **fields) -> dict:
    unit, name = id.split(":", 1)
    return {
        "id": id,
        "unit": unit,
        "name": name.split("@")[0].split(".")[-1],
        "file": ORDERS_YML,
        "line": 1,
        "nodes": ["orders"],
        "columns": [],
        "fields": {},
        "explore": None,
        "charts": [],
        "expect": "resolved",
        "unknown_reason": None,
        "reason": "written for the test",
        **fields,
    }


def label(*links: dict, paths: tuple[str, ...] = (".",)) -> dict:
    return {
        "repo": REPO,
        "url": "https://example.invalid/impact-shop",
        "sha": "0" * 40,
        "scan": {"paths": list(paths), "workspace": "."},
        "dbt_projects": ["."],
        "lightdash_content": ["lightdash/charts"],
        "out_of_scope": [],
        "links": list(links),
    }


def column(name: str, node: str = "orders") -> dict:
    return {"node": node, "column": name}


TABLE = link("table:orders", columns=["order_id", "order_total", "customer_id"])
METRIC = link("metric:orders.total_revenue", columns=[column("order_total")])
DIMENSION = link("dimension:orders.big_order", columns=[column("order_total")])
JOIN = link(
    "join:orders.customer_revenue",
    nodes=["customer_revenue", "orders"],
    columns=[column("customer_id"), column("customer_id", "customer_revenue")],
)
CHART = link(
    "chart:revenue-by-customer",
    file=CHART_FILE,
    explore="orders",
    fields={
        "orders_customer_id": column("customer_id"),
        "orders_revenue": column("order_total"),
    },
)


def rows_of(found: dict, scan: str = "labelled_paths") -> dict[str, dict]:
    (repo,) = found["repos"]
    return {row["id"]: row for row in repo[scan]["rows"]}


def test_a_repository_is_scored_unit_by_unit(lightdash, work):
    links = (TABLE, METRIC, DIMENSION, JOIN, CHART)
    found = score.evaluate(lightdash, "lightdash", [label(*links)], work)
    rows = rows_of(found)
    for entry in links:
        assert rows[entry["id"]]["outcome"] == "correct", rows[entry["id"]]
    assert rows["metric:orders.total_revenue"]["columns"] == {
        "labelled": 1,
        "correct": 1,
        "reasons": {},
    }
    # A chart's fields are scored one by one, a custom metric by what it is built on
    assert rows["chart:revenue-by-customer"]["columns"] == {
        "labelled": 2,
        "correct": 2,
        "reasons": {},
    }
    summary = found["summary"]["labelled_paths"]
    assert (summary["correct"], summary["misses"], summary["false_positives"]) == (5, 0, 0)
    assert summary["columns"]["fields_correct"] == 4
    assert found["summary"]["default_paths"]["correct"] == 5


def test_a_join_the_reader_does_not_link_is_the_wrong_node_set(lightdash, work):
    orders = work / "example_impact-shop" / ORDERS_YML
    text = orders.read_text(encoding="utf-8").replace("join: customer_revenue", "join: nowhere")
    orders.write_text(text, encoding="utf-8")
    nowhere = {**JOIN, "id": "join:orders.nowhere", "name": "nowhere"}
    row = rows_of(score.evaluate(lightdash, "lightdash", [label(nowhere)], work))[nowhere["id"]]
    assert (row["outcome"], row["reason"], row["missing"]) == (
        "miss",
        "wrong node set",
        ["customer_revenue"],
    )


def test_a_metric_on_a_model_lightdash_does_not_see_answers_none(lightdash, work):
    disabled = link("metric:orders.gone", nodes=[], expect="none")
    found = score.evaluate(lightdash, "lightdash", [label(TABLE, disabled)], work)
    assert rows_of(found)["metric:orders.gone"]["outcome"] == "correct"


def test_units_no_label_expects_are_false_positives(lightdash, work):
    found = score.evaluate(lightdash, "lightdash", [label(TABLE)], work)
    positives = found["repos"][0]["labelled_paths"]["false_positives"]
    assert {p["id"] for p in positives} == {
        "metric:orders.total_revenue",
        "dimension:orders.big_order",
        "join:orders.customer_revenue",
        "chart:revenue-by-customer",
    }


def test_a_chart_on_a_field_the_explore_does_not_have_answers_unknown(lightdash, work):
    chart = work / "example_impact-shop" / CHART_FILE
    text = chart.read_text(encoding="utf-8").replace(
        "    - orders_customer_id", "    - orders_customer_id\n    - orders_nowhere_month"
    )
    chart.write_text(text, encoding="utf-8")
    unknown = {**CHART, "expect": "unknown", "unknown_reason": "no such field"}
    row = rows_of(score.evaluate(lightdash, "lightdash", [label(unknown)], work))[CHART["id"]]
    assert row["outcome"] == "unknown_legit", row


def test_the_lightdash_reader_s_hash_covers_its_linker_and_the_dbt_parser(lightdash):
    files = [p.relative_to(score.CORE).as_posix() for p in score.hash_files(lightdash)]
    assert {
        "readers/lightdash/scan.py",
        "readers/lightdash/link.py",
        "readers/lightdash/tables.py",
        "parsers/dbt_parser.py",
    } <= set(files)
    assert not any(f.startswith(("readers/looker/", "readers/powerbi/")) for f in files)
    assert re.fullmatch(r"[0-9a-f]{64}", score.reader_hash(lightdash))


def test_the_frozen_hash_is_the_one_tool_py_records(lightdash):
    """The reader scored is the reader frozen: a change to it after the freeze shows here, and
    needs a new freeze and a new run, not an edit of the old one's result."""
    recorded = re.search(r"reader_sha256 ([0-9a-f]{64})", lightdash.__doc__ or "")
    assert recorded is not None
    of = {
        result.name: json.loads(result.read_text(encoding="utf-8"))["reader_sha256"]
        for result in (CORPUS / "lightdash" / "results").glob("*.json")
    }
    # Those named for what came after the freeze are a changed reader's, on seen repositories
    frozen = {name: sha for name, sha in of.items() if not name.startswith("after-")}
    assert {"first.json", "rescored.json"} <= set(frozen)
    assert set(frozen.values()) == {recorded.group(1)}
    assert recorded.group(1) not in {sha for name, sha in of.items() if name not in frozen}
