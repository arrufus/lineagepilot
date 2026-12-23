"""Scoring the Looker reader on its held-out corpus (task 9.9): corpus/looker/tool.py, with the
shared corpus/bi.py and corpus/dbt_files.py.

The corpus needs third-party repositories, so it is scored by hand, never in CI. These tests
score the reader offline, on fixtures/impact-shop's LookML, with labels written here in the
corpus's format (corpus/looker/README.md), against the manifest impact-shop commits and against
one written from its files.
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
COMMITTED = {"manifest": "target/manifest.json", "catalog": "target/catalog.json"}


@pytest.fixture
def looker(tmp_path, monkeypatch):
    found = score.tool("looker")
    targets = tmp_path / "targets.json"
    targets.write_text(json.dumps({REPO: {".": FROM_FILES}}), encoding="utf-8")
    monkeypatch.setattr(found, "TARGETS", targets)
    return found


def use(looker, entry: dict) -> None:
    looker.TARGETS.write_text(json.dumps({REPO: {".": entry}}), encoding="utf-8")


@pytest.fixture
def work(tmp_path):
    """impact-shop checked out as fetch would leave a repository: the dbt project at its root,
    its LookML in looker/."""
    target = tmp_path / "work" / "example_impact-shop"
    shutil.copytree(
        IMPACT_SHOP,
        target,
        ignore=shutil.ignore_patterns(
            "dags", "dagster", "variants", "changes", "lightdash", "powerbi"
        ),
    )
    return tmp_path / "work"


def link(id: str, **fields) -> dict:
    unit, name = id.split(":", 1)
    return {
        "id": id,
        "unit": unit,
        "name": name.split("@")[0].split(".")[-1],
        "file": "looker/orders.view.lkml",
        "line": 1,
        "nodes": ["orders"],
        "other_nodes": [],
        "fields": {},
        "views": [],
        "explores": [],
        "lookml_model": None,
        "expect": "resolved",
        "unknown_reason": None,
        "reason": "written for the test",
        **fields,
    }


def label(*links: dict, paths: tuple[str, ...] = ("looker",)) -> dict:
    return {
        "repo": REPO,
        "url": "https://example.invalid/impact-shop",
        "sha": "0" * 40,
        "scan": {"paths": list(paths), "workspace": "."},
        "dbt_projects": ["."],
        "lookml_projects": ["looker"],
        "out_of_scope": [],
        "links": list(links),
    }


def column(name: str) -> list[dict]:
    return [{"node": "orders", "column": name}]


ORDERS = link(
    "view:orders",
    fields={
        "order_id": column("order_id"),
        "customer_id": column("customer_id"),
        "order_total": column("order_total"),
        "revenue": column("order_total"),
    },
)
EXPLORE = link("explore:shop.orders", file="looker/shop.model.lkml", line=6, views=["orders"])
# Liquid chooses its table, so only unknown is right
REGIONAL = link(
    "view:regional_orders",
    file="looker/regional_orders.view.lkml",
    line=2,
    nodes=[],
    expect="unknown",
    unknown_reason="Liquid chooses the table",
)


def rows_of(found: dict, scan: str = "labelled_paths") -> dict[str, dict]:
    (repo,) = found["repos"]
    return {row["id"]: row for row in repo[scan]["rows"]}


@pytest.mark.parametrize("entry", [FROM_FILES, COMMITTED], ids=["written", "committed"])
def test_a_repository_is_scored_unit_by_unit(looker, work, entry):
    use(looker, entry)
    found = score.evaluate(looker, "looker", [label(ORDERS, EXPLORE, REGIONAL)], work)
    rows = rows_of(found)
    assert rows["view:orders"]["outcome"] == "correct", rows["view:orders"]
    assert rows["view:orders"]["confidence"] == "inferred"
    assert rows["view:orders"]["columns"] == {"labelled": 4, "correct": 4, "reasons": {}}
    assert rows["explore:shop.orders"]["outcome"] == "correct"
    assert rows["view:regional_orders"]["outcome"] == "unknown_legit"
    summary = found["summary"]["labelled_paths"]
    assert {k: summary[k] for k in ("correct", "misses", "legit_unknowns", "false_positives")} == {
        "correct": 2,
        "misses": 0,
        "legit_unknowns": 1,
        "false_positives": 0,
    }
    assert summary["columns"]["fields_correct"] == 4
    assert summary["by_unit"]["view"]["expected_links"] == 2
    # The default, the whole workspace, finds the same LookML here
    assert found["summary"]["default_paths"]["correct"] == 2


def test_a_view_linked_where_the_label_expects_none_is_a_miss_and_a_false_positive(looker, work):
    found = score.evaluate(
        looker, "looker", [label({**ORDERS, "nodes": [], "fields": {}, "expect": "none"})], work
    )
    row = rows_of(found)["view:orders"]
    assert (row["outcome"], row["reason"], row["got"]) == (
        "miss",
        "linked where the label expects no read",
        ["orders"],
    )
    positives = found["repos"][0]["labelled_paths"]["false_positives"]
    # The explore on it is one too, as no label expects it
    assert {(p["id"], p["why"]) for p in positives} == {
        ("view:orders", "the label expects no read"),
        ("explore:shop.orders", "no label expects it"),
    }


def test_a_view_no_label_expects_is_a_false_positive(looker, work):
    found = score.evaluate(looker, "looker", [label(EXPLORE)], work)
    (positive,) = found["repos"][0]["labelled_paths"]["false_positives"]
    assert (positive["id"], positive["nodes"], positive["why"]) == (
        "view:orders",
        ["orders"],
        "no label expects it",
    )
    assert found["summary"]["labelled_paths"]["false_positives"] == 1
    # An unknown no label expects is listed apart
    (extra,) = found["repos"][0]["labelled_paths"]["unexpected_unknown_links"]
    assert extra["id"] == "view:regional_orders"


def test_the_wrong_node_set_is_a_miss(looker, work):
    found = score.evaluate(
        looker, "looker", [label({**ORDERS, "nodes": ["orders", "customer_revenue"]})], work
    )
    row = rows_of(found)["view:orders"]
    assert (row["reason"], row["missing"], row["extra"]) == (
        "wrong node set",
        ["customer_revenue"],
        [],
    )


def test_a_view_that_reads_nothing_answers_a_label_that_expects_none(looker, work):
    (work / "example_impact-shop" / "looker" / "elsewhere.view.lkml").write_text(
        "view: elsewhere {\n  sql_table_name: other.table ;;\n}\n", encoding="utf-8"
    )
    elsewhere = link("view:elsewhere", file="looker/elsewhere.view.lkml", nodes=[], expect="none")
    found = score.evaluate(looker, "looker", [label(elsewhere)], work)
    assert rows_of(found)["view:elsewhere"]["outcome"] == "correct"


def test_a_column_the_manifest_does_not_document_is_its_own_reason(looker, work):
    view = work / "example_impact-shop" / "looker" / "orders.view.lkml"
    text = view.read_text(encoding="utf-8").replace(
        "  measure: revenue {",
        "  dimension: status {\n    sql: ${TABLE}.status ;;\n  }\n\n  measure: revenue {",
    )
    view.write_text(text, encoding="utf-8")
    fields = {**ORDERS["fields"], "status": column("status")}
    found = score.evaluate(looker, "looker", [label({**ORDERS, "fields": fields})], work)
    row = rows_of(found)["view:orders"]
    assert row["outcome"] == "correct"
    assert row["columns"] == {
        "labelled": 5,
        "correct": 4,
        "reasons": {"dbt column not in the manifest's docs (no catalog)": 1},
    }


def test_a_label_with_no_record_and_no_unknown_is_not_found(looker, work):
    ghost = link("view:ghost", file="looker/ghost.view.lkml")
    found = score.evaluate(looker, "looker", [label(ghost)], work)
    assert rows_of(found)["view:ghost"]["reason"] == "not found: no record and no unknown"


def test_a_project_with_no_target_is_refused(looker, work):
    looker.TARGETS.write_text("{}", encoding="utf-8")
    with pytest.raises(SystemExit, match="targets.json has no entry"):
        score.evaluate(looker, "looker", [label(ORDERS)], work)


def test_the_looker_reader_s_hash_covers_its_linker_and_what_it_leans_on(looker):
    files = [p.relative_to(score.CORE).as_posix() for p in score.hash_files(looker)]
    assert {
        "readers/looker/scan.py",
        "readers/looker/link.py",
        "readers/looker/link_content.py",
        "readers/common/references.py",
        "parsers/sql_lineage.py",
        "graph/ids.py",
    } <= set(files)
    assert not any(f.startswith(("readers/dagster/", "readers/powerbi/")) for f in files)
    assert re.fullmatch(r"[0-9a-f]{64}", score.reader_hash(looker))


def test_the_frozen_hash_is_the_one_tool_py_records(looker):
    """The reader scored is the reader frozen: a change to it after the freeze shows here, and
    needs a new freeze and a new run, not an edit of the old one's result."""
    recorded = re.search(r"reader_sha256 ([0-9a-f]{64})", looker.__doc__ or "")
    assert recorded is not None
    of = {
        result.name: json.loads(result.read_text(encoding="utf-8"))["reader_sha256"]
        for result in (CORPUS / "looker" / "results").glob("*.json")
    }
    # Those named for what came after the freeze are a changed reader's, on seen repositories
    frozen = {name: sha for name, sha in of.items() if not name.startswith("after-")}
    assert {"first.json", "rescored.json"} <= set(frozen)
    assert set(frozen.values()) == {recorded.group(1)}
    assert recorded.group(1) not in {sha for name, sha in of.items() if name not in frozen}


def test_a_view_s_nodes_are_its_table_s_not_those_its_fields_or_explore_name(looker, work):
    """As the labels' view nodes are: the linker also makes a view read the views its fields and
    its native derived table's explore name, for impact, but those are not its table's."""
    (work / "example_impact-shop" / "looker" / "more.view.lkml").write_text(
        """view: order_summary {
  derived_table: {
    explore_source: orders {
      column: order_id {}
      column: order_total {}
    }
  }
  dimension: order_id {}
}

view: big_spenders {
  sql_table_name: impact_shop.main.customer_revenue ;;
  dimension: big_order {
    sql: ${orders.order_total} > 100 ;;
  }
}

view: summary_counts {
  derived_table: {
    sql: SELECT order_total, missing, ROW_NUMBER() OVER (ORDER BY order_total DESC) AS rank
      FROM ${order_summary.SQL_TABLE_NAME} ;;
  }
  dimension: order_total {
    type: number
  }
  dimension: missing {}
}

view: order_rollup {
  derived_table: {
    sql: SELECT order_id FROM ${orders.SQL_TABLE_NAME} ;;
  }
  dimension: order_id {
    sql: ${TABLE}.order_id ;;
  }
}
""",
        encoding="utf-8",
    )
    more = "looker/more.view.lkml"
    links = (
        link("view:order_summary", file=more, nodes=[], expect="none"),
        link("view:big_spenders", file=more, nodes=["customer_revenue"]),
        link("view:order_rollup", file=more, nodes=["orders"]),
        # Its table reads a native derived table's, so no dbt relation. order_total is traced
        # through that table's column (LP-vyq), but missing, which it does not have, cannot be:
        # an unknown about that field, which does not make the view unknown
        link("view:summary_counts", file=more, nodes=[], expect="none"),
    )
    rows = rows_of(score.evaluate(looker, "looker", [label(*links)], work))
    for id in (
        "view:order_summary",
        "view:big_spenders",
        "view:order_rollup",
        "view:summary_counts",
    ):
        assert rows[id]["outcome"] == "correct", rows[id]
    records = looker.SCANS["labelled_paths"](work / "example_impact-shop", label(*links))["records"]
    (counts,) = [r for r in records if r["id"] == "view:summary_counts"]
    assert counts["unknowns"] and not counts["unit_unknown"] and counts["status"] == "none"


def test_a_dimension_group_answers_for_its_timeframes_and_intervals(looker):
    group, other = {"columns": [("orders", "created_at")]}, {"columns": []}
    fields = {"orders.created": group, "orders.created_by": other}
    assert looker.field("orders.created_date", fields) is group
    assert looker.field("Orders.Created_Month_Name", fields) is group
    assert looker.field("orders.days_created", fields) is group
    assert looker.field("orders.created_by", fields) is other
    assert looker.field("orders.created_soon", fields) is None
