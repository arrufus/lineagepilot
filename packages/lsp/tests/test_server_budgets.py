"""The budget harness's own parts (task 7.10, LP-rpj): each reader's workload, and the budget check.

The harness itself runs by hand on the 5,000-model synthetic project (scripts/server_budgets.py).
These check, on fixtures/impact-shop, that a workload is what the readers read, so a measurement
is of real work.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
from lineagepilot_core.graph.build import build_dbt_graph
from lineagepilot_core.parsers import DbtParser
from lineagepilot_core.readers import registry

from lineagepilot_lsp.locate import Locator
from lineagepilot_lsp.project import read_project

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import server_budgets  # noqa: E402

ARTIFACTS = Path(__file__).resolve().parents[3] / "fixtures" / "impact-shop" / "target"


def parse(project: Path):
    return DbtParser().parse(
        {
            "manifest_path": str(project / "target" / "manifest.json"),
            "catalog_path": str(project / "target" / "catalog.json"),
        }
    )


def test_the_semantic_workload_is_a_layer_the_reader_links_whole(tmp_path):
    project = tmp_path / "project"
    workloads = server_budgets.make_project(ARTIFACTS, project, ["dbt_semantic"])
    # The mart and customer_revenue have a key and numbers; one ratio, one saved query, in
    # the marts folder's YAML and the shared file
    semantic = workloads["dbt_semantic"]
    assert {k: semantic[k] for k in ("semantic_models", "metrics", "saved_queries")} == {
        "semantic_models": 2,
        "metrics": 3,
        "saved_queries": 1,
    }
    assert semantic["yaml_files"] == 2 and semantic["yaml_mb"] >= 0
    graph = build_dbt_graph(parse(project))
    assert graph.unresolved == []
    semantic = [n for n in graph.nodes.values() if n.tool == "dbt_semantic"]
    assert {n.subkind for n in semantic} == {"semantic_model", "metric", "saved_query"}
    # The expression dimension is parsed, and a metric's filter reads it
    band = "semantic_model.impact_shop.orders#order_total_band"
    assert graph.columns[band].semantic_type == "dimension"
    readers = {e.upstream for e in graph.in_edges(band)}
    assert "metric.impact_shop.orders_order_total" in readers
    # The YAML written for it places every node at its own entry, as a project's would
    locator = Locator(read_project(project))
    for node in semantic:
        found = locator.node(node)
        assert found is not None and found[1] is not None, node.id
        line = found[0].read_text().splitlines()[found[1].start_line]
        assert line.strip().endswith(f"name: {node.name}"), (node.id, line)
    linked = server_budgets.link_semantic(project)
    assert linked["unresolved"] == 0 and linked["fields"] > 0 and linked["column_reads"] > 0


def test_the_airflow_workload_and_none(tmp_path):
    project = tmp_path / "with"
    assert server_budgets.make_project(ARTIFACTS, project, ["airflow"]) == {
        "airflow": {"dag_files": 51, "shell_tasks": 2000, "cosmos_dags": 1}
    }
    assert len(list((project / "dags").glob("*.py"))) == 51
    # Without the semantic layer, the manifest is the artifacts' own
    assert (project / "target" / "manifest.json").resolve() == (
        ARTIFACTS / "manifest.json"
    ).resolve()
    bare = tmp_path / "without"
    assert server_budgets.make_project(ARTIFACTS, bare, []) == {}
    assert not (bare / "dags").exists()
    # Every node's files are there, so a review finds the manifest has seen them
    manifest = json.loads((ARTIFACTS / "manifest.json").read_text())
    orders = manifest["nodes"]["model.impact_shop.orders"]
    assert (bare / orders["original_file_path"]).read_text() == orders["raw_code"]


def test_every_reader_of_the_server_has_a_workload_and_its_folder():
    assert set(registry.READERS) <= set(server_budgets.READERS)
    assert set(server_budgets.FOLDERS) == set(registry.READERS)
    options = server_budgets.reader_options(["looker", "dbt_semantic"])
    assert options == {
        reader.option: ["looker"] if tool == "looker" else []
        for tool, reader in registry.READERS.items()
    }
    # None chosen: every reader is given no folders, so it reads nothing
    assert set(map(tuple, server_budgets.reader_options([]).values())) == {()}


WORKLOADS = {
    "airflow": {"dag_files": 51, "shell_tasks": 2000, "cosmos_dags": 1},
    "dagster": {"locations": 3, "jobs": 8, "schedules": 8, "downstream_assets": 5},
    "databricks": {
        "jobs": 8,
        "dbt_tasks": 8,
        "sql_tasks": 5,
        "schedules": 8,
        "declarative_pipelines": 6,
        "datasets": 12,
    },
    "dlt": {"pipelines": 1, "resources": 2, "dbt_runs": 1},
    "github_actions": {
        "workflows": 8,
        "jobs": 16,
        "actions": 1,
        "reusable_workflows": 1,
        "pull_request_workflows": 1,
    },
    "meltano": {"extractors": 1, "streams": 2, "jobs": 1},
    "openlineage": {"files": 2, "jobs": 3, "events": 5},
    "looker": {"views": 4, "dimensions": 11, "explores": 4, "dashboards": 100},
    "lightdash": {"tables": 4, "metrics": 7, "charts": 2000, "dashboards": 200},
    "powerbi": {"semantic_models": 4, "tables": 4, "visuals": 800},
}


@pytest.mark.parametrize("tool", sorted(registry.READERS))
def test_a_reader_s_workload_is_read_and_linked_whole(tool, tmp_path):
    """On impact-shop: what the workload writes, its reader reads and links, with no unknowns and
    no problems, so a measurement on 5,000 models is of real work."""
    project = tmp_path / "project"
    assert server_budgets.make_project(ARTIFACTS, project, [tool]) == {tool: WORKLOADS[tool]}
    reader = registry.READERS[tool]
    manifest = project / "target" / "manifest.json"
    # Lightdash's tables are in the manifest's meta, so its manifest is the workload's own
    assert manifest.is_symlink() is (tool not in server_budgets.IN_MANIFEST)
    scan = reader.read(project, project, server_budgets.FOLDERS[tool], manifest)
    graph = build_dbt_graph(parse(project))
    reader.link(graph, scan)
    summary = reader.summary_json(graph)
    assert summary["analysed"] and summary["links"] > 0
    assert summary["unknowns"] == 0 and summary["unlinked"] == 0 and summary["problems"] == []
    if tool in registry.PIPELINE_READERS:
        assert summary["pipelines"] > 0 and summary["tasks"] > 0
    else:
        assert summary["consumers"] > 0


@pytest.mark.skipif(sys.platform == "win32", reason="the harness runs on macOS and Linux")
def test_the_server_keeps_its_peak_memory_in_bytes(tmp_path):
    out = tmp_path / "peak"
    wrapper = server_budgets.SERVER.replace('"lineagepilot_lsp"', '"this"')  # a module that exits
    subprocess.run([sys.executable, "-I", "-c", wrapper, str(out)], check=True, capture_output=True)
    assert 2**20 < int(out.read_text()) < 2**32


def run_with(**values) -> dict:
    run = {
        "first_graph_s": 0.8,
        "codelens_p95_ms": 1.0,
        "codelens_p95_while_reading_ms": 5.0,
        "codelens_yaml_p95_ms": 20.0,
        "impact_max_ms": 2.0,
        "impact_max_while_reading_ms": 50.0,
        "review_100_models_ms": 120.0,
        "server_peak_mb": 400.0,
    }
    return {**run, **values}


EVERY_READER = {tool: {} for tool in server_budgets.READERS}


def test_every_budget_is_checked_and_a_miss_is_said():
    held = server_budgets.checked({"readers": EVERY_READER, "cold": run_with(), "warm": run_with()})
    assert len(held) == len(server_budgets.BUDGETS) and all(b["held"] for b in held)
    review = [b for b in held if b["measure"] == "review_100_models_ms"]
    assert {b["budget"] for b in review} == {300} and {b["run"] for b in review} == {"cold", "warm"}
    missed = server_budgets.checked(
        {
            "readers": EVERY_READER,
            "cold": run_with(server_peak_mb=610.0, impact_max_while_reading_ms=420.0),
            "warm": run_with(review_100_models_ms=None, codelens_yaml_p95_ms=850.2),
        }
    )
    assert [(b["run"], b["measure"]) for b in missed if not b["held"]] == [
        ("warm", "codelens_yaml_p95_ms"),
        ("cold", "impact_max_while_reading_ms"),
        ("warm", "review_100_models_ms"),
        ("cold", "server_peak_mb"),
    ]


def test_a_budget_measured_only_with_a_reader_is_left_out_without_it():
    """The semantic layer's YAML is there to be lensed only with its workload (LP-y3w)."""
    results = {"readers": {"airflow": {}}, "cold": run_with(), "warm": run_with()}
    checked = server_budgets.checked(results)
    measures = {b["measure"] for b in checked}
    assert "codelens_yaml_p95_ms" not in measures and "codelens_p95_ms" in measures
    assert len(checked) == len(server_budgets.BUDGETS) - 2
    assert server_budgets.checked({**results, "readers": {}}) == checked


def test_a_versioned_mart_is_read_by_its_latest_version_only():
    def model(uid, path, **version):
        return {"unique_id": uid, "resource_type": "model", "original_file_path": path, **version}

    nodes = [
        model("model.p.carts.v1", "models/marts/carts_v1.sql", version=1, latest_version=2),
        model("model.p.carts.v2", "models/marts/carts_v2.sql", version=2, latest_version=2),
        model("model.p.orders", "models/marts/orders.sql"),
        model("model.p.stg_orders", "models/staging/stg_orders.sql"),
    ]
    manifest = {"nodes": {n["unique_id"]: n for n in nodes}}
    assert [n["unique_id"] for n in server_budgets.marts_of(manifest)] == [
        "model.p.carts.v2",
        "model.p.orders",
    ]


def test_a_reader_that_did_not_read_its_workload_whole_is_said():
    linked = {"links": 40, "unknowns": 0}
    results = {
        "cold": {"readers": {"looker": linked, "dagster": {"links": 0, "unknowns": 4012}}},
        "warm": {"readers": {"looker": {"links": 40, "unknowns": 2}, "dagster": linked}},
    }
    assert server_budgets.not_read_whole(results) == [
        "cold dagster: 0 links, 4012 unknowns",
        "warm looker: 40 links, 2 unknowns",
    ]
    assert server_budgets.not_read_whole({"cold": {"readers": {}}, "warm": {"readers": {}}}) == []


def status(columns, indexing, **stages):
    readers = [{"tool": tool, "stage": stage} for tool, stage in stages.items()]
    return {"columnLineage": columns, "indexing": indexing, "readers": readers}


def test_the_readers_are_read_once_they_have_linked_on_the_full_graph():
    # A cold start (LP-xfyd): each reader links on the model-level graph, then again on the full
    # graph from the same scan, and is said to be scanning until it has
    updates = [
        (1.0, status("computing", True, looker="scanning", powerbi="scanning")),
        (2.0, status("computing", True, looker="done", powerbi="done")),
        (5.0, status("done", False, looker="scanning", powerbi="scanning")),
        (5.5, status("done", False, looker="done", powerbi="scanning")),
    ]
    assert not server_budgets.read_whole(updates)
    assert server_budgets.linked_at(updates, "looker") == 5.5
    updates.append((6.5, status("done", False, looker="done", powerbi="failed")))
    assert server_budgets.read_whole(updates)
    assert server_budgets.linked_at(updates, "powerbi") == 6.5
    # A warm start has the full graph only
    warm = [
        (0.5, status("done", False, looker="scanning")),
        (0.9, status("done", False, looker="done")),
    ]
    assert server_budgets.read_whole(warm) and server_budgets.linked_at(warm, "looker") == 0.9
    assert not server_budgets.read_whole([(0.1, status("done", False))])  # no reader yet


def test_with_unknown_jobs_dagster_selects_by_name_and_is_meant_to(tmp_path, monkeypatch):
    """At 5,000 models, 500 names pass the reader's limit on a selector's length, so every
    definition, job and schedule is unknown (LP-y3w); impact-shop's few names do not."""
    monkeypatch.setattr(server_budgets, "UNKNOWN_JOBS", True)
    project = tmp_path / "project"
    workload = server_budgets.make_project(ARTIFACTS, project, ["dagster"])["dagster"]
    assert workload == {**WORKLOADS["dagster"], "all_unknown": True}
    text = (project / "dagster" / "location_0.py").read_text()
    assert "@dbt_assets(" in text and 'select="path:' not in text
    unknown = {"readers": {"dagster": {"links": 0, "unknowns": 4010}}}
    assert server_budgets.not_read_whole({"cold": unknown, "warm": unknown}) == []


@pytest.mark.parametrize("value", ["nope", "airflow,nope"])
def test_an_unknown_reader_is_refused(value, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["server_budgets.py", str(ARTIFACTS), "--readers", value])
    with pytest.raises(SystemExit):
        server_budgets.main()
    assert "no reader 'nope'" in capsys.readouterr().err
