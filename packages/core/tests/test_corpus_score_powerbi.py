"""Scoring the Power BI reader on its held-out corpus (task 9.9): corpus/powerbi/tool.py, with the
shared corpus/bi.py and corpus/dbt_files.py.

The corpus needs third-party repositories, so it is scored by hand, never in CI. These tests
score the reader offline, on fixtures/impact-shop's Power BI Project, with labels written here in
the corpus's format (corpus/powerbi/README.md), against the manifest impact-shop commits and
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

CORPUS = Path(__file__).resolve().parents[3] / "corpus"
sys.path.insert(0, str(CORPUS))
import score  # noqa: E402

REPO = "example/impact-shop"
FROM_FILES = {"adapter": "duckdb", "database": "impact_shop", "schema": "main"}
COMMITTED = {"manifest": "target/manifest.json", "catalog": "target/catalog.json"}
MODEL = "powerbi/Shop.SemanticModel"
TABLES = f"{MODEL}/definition/tables"
PAGES = "powerbi/Shop.Report/definition/pages"
# A calculated table on Orders, and a table of measures only, one of them on Orders
MORE_TABLES = {
    "Customers.tmdl": (
        "table Customers\n"
        "\tcolumn 'Customer ID'\n"
        "\t\tdataType: int64\n"
        "\t\tsourceColumn: [Customer ID]\n"
        "\n"
        "\tpartition Customers = calculated\n"
        "\t\tmode: import\n"
        "\t\tsource = DISTINCT(Orders[Customer ID])\n"
    ),
    "Measures.tmdl": (
        "table Measures\n"
        "\tmeasure 'Big Revenue' = CALCULATE([Revenue], Orders[Order Total] > 100)\n"
        "\n"
        "\tcolumn Dummy\n"
        "\t\tdataType: string\n"
        "\t\tsourceColumn: Dummy\n"
        "\n"
        "\tpartition Measures = m\n"
        "\t\tmode: import\n"
        "\t\tsource =\n"
        "\t\t\t\tlet\n"
        '\t\t\t\t    Source = #table({"Dummy"}, {{"x"}})\n'
        "\t\t\t\tin\n"
        "\t\t\t\t    Source\n"
    ),
}


@pytest.fixture
def powerbi(tmp_path, monkeypatch):
    found = score.tool("powerbi")
    targets = tmp_path / "targets.json"
    targets.write_text(json.dumps({REPO: {".": FROM_FILES}}), encoding="utf-8")
    monkeypatch.setattr(found, "TARGETS", targets)
    return found


def use(powerbi, entry: dict) -> None:
    powerbi.TARGETS.write_text(json.dumps({REPO: {".": entry}}), encoding="utf-8")


@pytest.fixture
def work(tmp_path):
    """impact-shop checked out as fetch would leave a repository: the dbt project at its root,
    its Power BI Project in powerbi/."""
    target = tmp_path / "work" / "example_impact-shop"
    shutil.copytree(
        IMPACT_SHOP,
        target,
        ignore=shutil.ignore_patterns(
            "dags", "dagster", "variants", "changes", "looker", "lightdash"
        ),
    )
    return tmp_path / "work"


def link(id: str, **fields) -> dict:
    unit, name = id.split(":", 1)
    return {
        "id": id,
        "unit": unit,
        "name": name.split("/", 1)[1],
        "file": f"{TABLES}/Orders.tmdl",
        "line": 1,
        "nodes": ["orders"],
        "other_nodes": [],
        "fields": {},
        "model_fields": [],
        "columns": [],
        "report": None,
        "semantic_model": MODEL,
        "expect": "resolved",
        "unknown_reason": None,
        "reason": "written for the test",
        **fields,
    }


def label(*links: dict, paths: tuple[str, ...] = ("powerbi",)) -> dict:
    return {
        "repo": REPO,
        "url": "https://example.invalid/impact-shop",
        "sha": "0" * 40,
        "scan": {"paths": list(paths), "workspace": "."},
        "dbt_projects": ["."],
        "powerbi_projects": ["powerbi"],
        "out_of_scope": [],
        "links": list(links),
    }


def column(name: str) -> dict:
    return {"node": "orders", "column": name}


ORDERS = link(
    "table:Shop/Orders",
    fields={
        "Order ID": [column("order_id")],
        "Customer ID": [column("customer_id")],
        "Order Total": [column("order_total")],
    },
)
# Its table is named by the region when the query runs: only unknown is right
TARGETS = link("table:Shop/Targets", file=f"{TABLES}/Targets.tmdl", nodes=[], expect="unknown")
REVENUE = link("measure:Shop/Revenue", columns=[column("order_total")])
REVENUE_PAGE = link(
    "page:Shop/Revenue",
    file=f"{PAGES}/a1b2c3d4e5f6a7b8c9d0/page.json",
    report="powerbi/Shop.Report",
    columns=[column("customer_id"), column("order_total")],
)
ORDERS_PAGE = link(
    "page:Shop/Orders",
    file=f"{PAGES}/f0e9d8c7b6a5f4e3d2c1/page.json",
    report="powerbi/Shop.Report",
    columns=[column("customer_id"), column("order_id")],
)


def rows_of(found: dict, scan: str = "labelled_paths") -> dict[str, dict]:
    (repo,) = found["repos"]
    return {row["id"]: row for row in repo[scan]["rows"]}


@pytest.mark.parametrize("entry", [FROM_FILES, COMMITTED], ids=["written", "committed"])
def test_a_repository_is_scored_unit_by_unit(powerbi, work, entry):
    use(powerbi, entry)
    links = (ORDERS, TARGETS, REVENUE, REVENUE_PAGE, ORDERS_PAGE)
    found = score.evaluate(powerbi, "powerbi", [label(*links)], work)
    rows = rows_of(found)
    for entry_ in (ORDERS, REVENUE, REVENUE_PAGE, ORDERS_PAGE):
        assert rows[entry_["id"]]["outcome"] == "correct", rows[entry_["id"]]
    assert rows["table:Shop/Targets"]["outcome"] == "unknown_legit"
    assert rows["table:Shop/Orders"]["columns"] == {"labelled": 3, "correct": 3, "reasons": {}}
    assert rows["measure:Shop/Revenue"]["columns"]["correct"] == 1
    assert rows["page:Shop/Revenue"]["columns"]["correct"] == 1
    summary = found["summary"]["labelled_paths"]
    assert (summary["correct"], summary["misses"], summary["false_positives"]) == (4, 0, 0)
    assert found["summary"]["default_paths"]["correct"] == 4


def test_a_table_reads_what_its_partitions_read_not_its_measures(powerbi, work):
    """As the labels' tables do: a calculated table reads what its DAX names; a table of
    measures reads nothing of its own, though its measures read Orders."""
    for name, text in MORE_TABLES.items():
        (work / "example_impact-shop" / TABLES / name).write_text(text, encoding="utf-8")
    model = work / "example_impact-shop" / MODEL / "definition" / "model.tmdl"
    text = model.read_text(encoding="utf-8")
    model.write_text(text + "\nref table Customers\nref table Measures\n", encoding="utf-8")
    links = (
        link("table:Shop/Customers", file=f"{TABLES}/Customers.tmdl"),
        link("table:Shop/Measures", file=f"{TABLES}/Measures.tmdl", nodes=[], expect="none"),
        link("measure:Shop/Big Revenue", columns=[column("order_total")]),
    )
    rows = rows_of(score.evaluate(powerbi, "powerbi", [label(*links)], work))
    for entry in links:
        assert rows[entry["id"]]["outcome"] == "correct", rows[entry["id"]]


def test_a_table_linked_where_the_label_expects_none_is_a_false_positive(powerbi, work):
    found = score.evaluate(
        powerbi, "powerbi", [label({**ORDERS, "nodes": [], "fields": {}, "expect": "none"})], work
    )
    row = rows_of(found)["table:Shop/Orders"]
    assert (row["outcome"], row["reason"]) == ("miss", "linked where the label expects no read")
    positives = found["repos"][0]["labelled_paths"]["false_positives"]
    assert ("table:Shop/Orders", "the label expects no read") in {
        (p["id"], p["why"]) for p in positives
    }


def test_an_unknown_about_a_file_in_its_folder_answers_a_label_that_expects_unknown(powerbi, work):
    """A report bound to a model in the service is unknown at its definition.pbir; its pages,
    in the same folder, are not nodes."""
    pbir = work / "example_impact-shop" / "powerbi" / "Shop.Report" / "definition.pbir"
    data = json.loads(pbir.read_text(encoding="utf-8"))
    data["datasetReference"] = {
        "byConnection": {
            "connectionString": "Data Source=powerbi://example",
            "pbiModelDatabaseName": "x",
        }
    }
    pbir.write_text(json.dumps(data), encoding="utf-8")
    page = {**REVENUE_PAGE, "expect": "unknown", "nodes": [], "columns": []}
    page["file"] = "powerbi/Shop.Report/definition/pages/a1b2c3d4e5f6a7b8c9d0/page.json"
    row = rows_of(score.evaluate(powerbi, "powerbi", [label(page)], work))["page:Shop/Revenue"]
    assert row["outcome"] == "unknown_legit", row


def test_the_powerbi_reader_s_hash_covers_its_linkers(powerbi):
    files = [p.relative_to(score.CORE).as_posix() for p in score.hash_files(powerbi)]
    assert {
        "readers/powerbi/scan.py",
        "readers/powerbi/link.py",
        "readers/powerbi/link_report.py",
        "readers/powerbi/m_sources.py",
        "readers/common/references.py",
    } <= set(files)
    assert not any(f.startswith(("readers/looker/", "readers/lightdash/")) for f in files)
    assert re.fullmatch(r"[0-9a-f]{64}", score.reader_hash(powerbi))


def test_the_frozen_hash_is_the_one_tool_py_records(powerbi):
    """The reader scored is the reader frozen: a change to it after the freeze shows here, and
    needs a new freeze and a new run, not an edit of the old one's result."""
    recorded = re.search(r"reader_sha256 ([0-9a-f]{64})", powerbi.__doc__ or "")
    assert recorded is not None
    of = {
        result.name: json.loads(result.read_text(encoding="utf-8"))["reader_sha256"]
        for result in (CORPUS / "powerbi" / "results").glob("*.json")
    }
    # Those named for what came after the freeze are a changed reader's, on seen repositories
    frozen = {name: sha for name, sha in of.items() if not name.startswith("after-")}
    assert {"first.json", "rescored.json"} <= set(frozen)
    assert set(frozen.values()) == {recorded.group(1)}
    assert recorded.group(1) not in {sha for name, sha in of.items() if name not in frozen}


def test_a_measure_on_a_column_the_manifest_does_not_document_reads_its_node(powerbi, work):
    """The reader knows which node the column is of, and says the manifest does not document
    it: the measure reads that node, and its column is counted as not documented."""
    orders = work / "example_impact-shop" / TABLES / "Orders.tmdl"
    text = orders.read_text(encoding="utf-8").replace(
        "\tcolumn 'Order ID'",
        "\tmeasure Statuses = DISTINCTCOUNT(Orders[Status])\n\n"
        "\tcolumn Status\n\t\tdataType: string\n\t\tsourceColumn: status\n\n"
        "\tcolumn 'Order ID'",
    )
    orders.write_text(text, encoding="utf-8")
    statuses = link("measure:Shop/Statuses", columns=[column("status")])
    row = rows_of(score.evaluate(powerbi, "powerbi", [label(statuses)], work))[statuses["id"]]
    assert row["outcome"] == "correct", row
    assert row["columns"]["reasons"] == {"dbt column not in the manifest's docs (no catalog)": 1}
