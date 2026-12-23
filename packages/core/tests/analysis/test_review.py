"""The Change Impact Review on real dbt artifacts: fixtures/impact-shop, before and after a
column rename, both written by dbt (tasks 4.2 and 4.3, design sections 8 and 14)."""

from __future__ import annotations

import json
import shutil
import sys

import pytest
from support import (
    DBT_FIXTURES,
    IMPACT_SHOP,
    RENAME,
    apply_rename,
    copy_impact_shop,
    link_readers,
)

from lineagepilot_core.analysis.baseline import ManifestBaseline, load_baseline_manifest
from lineagepilot_core.analysis.review import (
    CATALOG_NOTE,
    COLUMNS_OFF_NOTE,
    COMPUTING_NOTE,
    BaseRef,
    ChangedFile,
    FileStatus,
    baseline_inputs,
    review_changes,
)
from lineagepilot_core.graph.ids import pipeline_node_id, pipeline_property, task_node_id
from lineagepilot_core.graph.model import (
    AirflowSummary,
    ColumnLineageStatus,
    Confidence,
    EdgeKind,
    Evidence,
    LineageState,
    Node,
    NodeKind,
    Origin,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.registry import READERS

S = "model.impact_shop"
SEMANTIC = "semantic_model.impact_shop"
METRIC = "metric.impact_shop"
QUERY = "saved_query.impact_shop"
ORDERS_SQL = "models/marts/orders.sql"
ORDERS_YML = "models/marts/orders.yml"
MODIFIED = FileStatus.MODIFIED


@pytest.fixture
def root(tmp_path):
    return copy_impact_shop(tmp_path / "impact_shop")


def graph_of(root, **kwargs):
    result = index_project(root, **kwargs)
    assert result.graph is not None, result.errors
    return result.graph


def changed(*paths, status=MODIFIED):
    return [ChangedFile(path, status) for path in paths]


def review(root, files, graph=None, **kwargs):
    return review_changes(graph or graph_of(root), files, read_project(root), **kwargs)


def by_id(entries):
    return {entry["id"]: entry for entry in entries}


def unknowns_of(result, subject):
    return [u for u in result["unknowns"] if u["subject"] == subject]


@pytest.fixture
def renamed(root):
    apply_rename(root)
    return review(root, changed(ORDERS_SQL, ORDERS_YML), base=BaseRef("origin/main", "a" * 40))


class TestAcceptanceScenario:
    """Design section 14, the dbt half: rename a mart column."""

    def test_the_changed_column_is_found(self, renamed):
        assert [n["id"] for n in renamed["changedNodes"]] == [f"{S}.orders"]
        node = renamed["changedNodes"][0]
        assert node["status"] == MODIFIED.value
        assert node["owner"] == "finance-data"
        assert [(f["path"], f["role"]) for f in node["files"]] == [
            (ORDERS_SQL, "definition"),
            (ORDERS_YML, "properties"),
        ]
        columns = node["columns"]
        assert columns["state"] == "known" and columns["baseline"] == "catalog"
        assert columns["removed"] == ["order_total"] and columns["added"] == ["total_usd"]
        assert renamed["summary"]["changedColumns"] == 2

    def test_downstream_models_are_reached_through_the_changed_column(self, renamed):
        hits = by_id(renamed["impacted"])
        revenue = hits[f"{S}.customer_revenue"]
        assert revenue["reach"] == "column" and revenue["columns"] == ["lifetime_value"]
        assert revenue["confidence"] == "inferred" and revenue["origins"] == ["compiled_sql"]
        assert revenue["via"] == [
            {
                "source": f"{S}.orders#order_total",
                "target": f"{S}.customer_revenue#lifetime_value",
                "confidence": "inferred",
                "origins": ["compiled_sql"],
            }
        ]
        tiers = hits[f"{S}.revenue_tiers"]
        assert tiers["reach"] == "column" and tiers["depth"] == 2

    def test_a_model_that_reads_other_columns_is_still_listed_at_model_level(self, renamed):
        counts = by_id(renamed["impacted"])[f"{S}.order_counts"]
        assert counts["reach"] == "model" and counts["confidence"] == "inferred"
        assert "none of the columns known to have changed" in counts["reason"]

    def test_the_exposure_and_its_owner_are_listed(self, renamed):
        exposure = by_id(renamed["impacted"])["exposure.impact_shop.revenue_dashboard"]
        assert exposure["kind"] == "exposure" and exposure["owner"] == "Revenue Analytics"
        assert exposure["reason"] == "uses the whole node"

    def test_owners_come_from_meta_owner_or_group_and_nobody_is_lost(self, renamed):
        owners = {o["owner"]: o["nodes"] for o in renamed["owners"]}
        assert owners["growth-analytics"] == [f"{S}.customer_revenue"]
        # dbt groups, no meta.owner: a model's and a saved query's
        assert owners["operations"] == [f"{S}.order_counts", f"{QUERY}.weekly_revenue"]
        assert owners["finance-analytics"] == [f"{METRIC}.revenue"]
        assert owners["finance-data"] == [f"{SEMANTIC}.orders"]
        assert owners[None] == [
            f"{METRIC}.average_order_value",
            f"{METRIC}.large_orders",
            f"{METRIC}.order_count",
            f"{S}.broken_report",
            f"{S}.revenue_tiers",
        ]
        assert [o["owner"] for o in renamed["owners"]][-1] is None

    def test_the_unparseable_model_is_under_unknowns(self, renamed):
        hit = by_id(renamed["impacted"])[f"{S}.broken_report"]
        assert hit["reach"] == "model"
        assert hit["reason"].startswith("column lineage unknown: SQL could not be parsed")
        found = unknowns_of(renamed, f"{S}.broken_report")
        assert [u["reference"] for u in found] == ["column lineage"]
        assert "could not be parsed" in found[0]["reason"]
        assert "\x1b" not in found[0]["reason"], "sqlglot's terminal escapes must not get through"

    def test_a_reader_that_was_never_asked_to_read_is_not_listed(self, renamed):
        """Airflow too: a review says "not analysed" only where a reader was left out (LP-kex)."""
        assert renamed["pipelines"] == [] and renamed["consumers"] == []
        assert "airflow" not in renamed, "protocol 2's, which the server adds for it (LP-jsw)"

    def test_the_summary_adds_up(self, renamed):
        summary = renamed["summary"]
        assert summary["impacted"] == {"consumer": 6, "exposure": 1, "model": 4}
        # Two models, the semantic model, and the two metrics that read its broken fields
        assert summary["impactedByColumn"] == 5
        assert summary["unknowns"] == len(renamed["unknowns"]) == 1
        assert summary["changedFiles"] == 2 and summary["changedNodes"] == 1
        assert renamed["base"] == {"ref": "origin/main", "commit": "a" * 40}
        assert renamed["notes"] == [CATALOG_NOTE]


class TestSemanticLayer:
    """Task 7.8: the semantic layer on the mart, in the same rename."""

    def test_the_metric_and_the_saved_query_are_listed_with_their_owners(self, renamed):
        hits = by_id(renamed["impacted"])
        revenue = hits[f"{METRIC}.revenue"]
        assert (revenue["kind"], revenue["tool"], revenue["subkind"]) == (
            "consumer",
            "dbt_semantic",
            "metric",
        )
        assert revenue["owner"] == "finance-analytics"
        # Reached through the measure it reads: the measure is its field
        assert (revenue["reach"], revenue["columns"], revenue["reason"]) == (
            "column",
            ["order_total"],
            None,
        )
        assert revenue["via"][0]["source"] == f"{SEMANTIC}.orders#order_total"
        query = hits[f"{QUERY}.weekly_revenue"]
        assert (query["owner"], query["reach"]) == ("operations", "model")
        assert query["exports"] == ["exports.weekly_revenue"]
        assert revenue["exports"] == []
        assert query["reason"] == "uses the whole node"
        assert hits[f"{SEMANTIC}.orders"]["columns"] == ["order_size", "order_total"]
        # The dimension a metric filters on carries the change too
        assert hits[f"{METRIC}.large_orders"]["columns"] == ["order_size"]

    def test_a_metric_that_reads_other_columns_is_listed_at_model_level(self, renamed):
        count = by_id(renamed["impacted"])[f"{METRIC}.order_count"]
        assert count["reach"] == "model"
        assert "none of the columns known to have changed" in count["reason"]

    def test_the_markdown_has_the_semantic_layer_in_dbt_s_section(self, renamed):
        markdown = renamed["markdown"]
        assert "1 semantic model, 4 metrics, 1 saved query" in markdown
        downstream = markdown.split("### Downstream impact")[1].split("### Pipelines")[0]
        assert "#### Semantic layer (6)" in downstream
        assert "| `revenue` (metric) | Field `order_total` |" in downstream
        assert "| `weekly_revenue` (saved query; exports `exports.weekly_revenue`) |" in downstream
        assert "`finance-analytics` |" in downstream
        assert "### Consumers" not in markdown  # the semantic layer is dbt's own

    def test_a_changed_semantic_yaml_is_its_definition(self, root):
        result = review(root, changed("models/marts/semantic.yml"))
        changed_nodes = by_id(result["changedNodes"])
        assert set(changed_nodes) == {
            f"{SEMANTIC}.orders",
            f"{METRIC}.revenue",
            f"{METRIC}.order_count",
            f"{METRIC}.large_orders",
            f"{METRIC}.average_order_value",
            f"{QUERY}.weekly_revenue",
        }
        revenue = changed_nodes[f"{METRIC}.revenue"]
        assert revenue["files"] == [
            {"path": "models/marts/semantic.yml", "status": "modified", "role": "definition"}
        ]
        assert revenue["columns"]["state"] == "not_compared"
        assert (
            revenue["columns"]["reason"] == "a change to the semantic layer is followed as a whole"
        )
        # Not mistaken for a file the manifest has not seen, and nothing is said about columns
        assert result["unknowns"] == []
        # Everything that reads it changed with it
        assert result["impacted"] == []


class TestFilesToNodes:
    def test_a_properties_file_alone_is_listed_but_not_followed(self, root):
        result = review(root, changed(ORDERS_YML))
        node = result["changedNodes"][0]
        assert node["status"] == "properties" and node["columns"]["state"] == "not_compared"
        assert result["impacted"] == []
        said = unknowns_of(result, f"{S}.orders")
        assert said[0]["reference"] == "properties" and ORDERS_YML in said[0]["reason"]

    def test_one_properties_file_touches_every_node_it_documents(self, root):
        result = review(root, changed("models/marts/marts.yml"))
        ids = [n["id"] for n in result["changedNodes"]]
        assert ids == [
            f"{S}.customer_revenue",
            f"{S}.order_counts",
            f"{S}.revenue_tiers",
            "exposure.impact_shop.revenue_dashboard",
        ]
        assert result["impacted"] == []

    def test_a_sources_file_is_a_properties_change_too(self, root):
        result = review(root, changed("models/staging/__sources.yml"))
        assert {n["kind"] for n in result["changedNodes"]} == {"source"}
        assert result["impacted"] == []

    @pytest.mark.parametrize(
        ("path", "reason"),
        [
            ("macros/cents_to_dollars.sql", "a macro"),
            ("dbt_project.yml", "project configuration"),
            ("packages.yml", "project configuration"),
        ],
    )
    def test_a_file_that_can_change_anything_is_an_unknown(self, root, path, reason):
        result = review(root, changed(path))
        assert reason in unknowns_of(result, path)[0]["reason"]
        assert result["changedNodes"] == []

    def test_a_new_model_the_manifest_has_not_seen_is_an_unknown(self, root):
        path = "models/marts/brand_new.sql"
        result = review(root, changed(path, status=FileStatus.UNTRACKED))
        assert "not in the manifest yet" in unknowns_of(result, path)[0]["reason"]

    def test_a_deleted_file_no_artifact_knows_is_an_unknown(self, root):
        path = "models/marts/gone.sql"
        result = review(root, changed(path, status=FileStatus.DELETED))
        assert "neither the manifest nor a baseline" in unknowns_of(result, path)[0]["reason"]

    @pytest.mark.parametrize(
        "path", ["README.md", "models/marts/docs.md", "tests/check_orders.sql", ".github/ci.yml"]
    )
    def test_other_files_are_listed_and_nothing_more(self, root, path):
        result = review(root, changed(path))
        assert result["otherFiles"] == [{"path": path, "status": "modified"}]
        assert result["unknowns"] == [] and result["changedNodes"] == []

    def test_dbt_s_own_output_is_left_out(self, root):
        result = review(root, changed("target/manifest.json", "target/compiled/x.sql"))
        assert result["otherFiles"] == [] and result["summary"]["changedFiles"] == 0

    def test_files_outside_the_workspace_are_counted(self, root):
        assert review(root, [], outside_workspace=3)["outsideWorkspace"] == 3

    def test_a_renamed_file_maps_through_its_old_path_on_an_old_manifest(self, root):
        moved = "models/marts/orders_mart.sql"
        shutil.move(root / ORDERS_SQL, root / moved)
        result = review(root, [ChangedFile(moved, FileStatus.RENAMED, ORDERS_SQL)])
        node = result["changedNodes"][0]
        assert node["id"] == f"{S}.orders" and node["status"] == "renamed"
        # The text has not changed, so the compiled SQL is still current
        assert node["columns"]["state"] == "known" and node["columns"]["removed"] == []

    def test_a_package_s_file_maps_by_its_path_inside_the_package(self, root):
        graph = graph_of(root)
        graph.nodes[f"{S}.orders"].package = "impact_shop"
        path = f"dbt_packages/impact_shop/{ORDERS_SQL}"
        result = review(root, changed(path), graph=graph)
        assert [n["id"] for n in result["changedNodes"]] == [f"{S}.orders"]

    def test_a_deleted_model_still_in_the_manifest_has_its_dependents_listed(self, root):
        (root / ORDERS_SQL).unlink()
        result = review(root, changed(ORDERS_SQL, status=FileStatus.DELETED))
        node = result["changedNodes"][0]
        assert node["status"] == "deleted" and node["columns"]["state"] == "not_compared"
        assert f"{S}.customer_revenue" in by_id(result["impacted"])


@pytest.fixture
def shop(tmp_path):
    """impact-shop with its DAG files, its LookML, its Lightdash chart and its Power BI Project,
    and every reader's read of them linked."""
    root = copy_impact_shop(tmp_path / "impact_shop", bi=True)
    graph = graph_of(root)
    link_readers(graph, root)
    return root, graph


DAILY = "dags/daily_marts.py"
ORDERS_VIEW = "looker/orders.view.lkml"
ORDERS_TABLE = "powerbi/Shop.SemanticModel/definition/tables/Orders.tmdl"


class TestFilesAReaderRead:
    """A file no dbt node maps to maps to what a reader read in it, and is followed (U3, LP-o59)."""

    def test_a_changed_dag_file_lists_its_dag_and_tasks(self, shop):
        root, graph = shop
        result = review(root, changed(DAILY), graph=graph)
        nodes = by_id(result["changedNodes"])
        assert set(nodes) == {
            "airflow:daily_marts",
            "airflow:daily_marts.marts",
            "airflow:daily_marts.notify_finance",
        }
        marts = nodes["airflow:daily_marts.marts"]
        assert (marts["kind"], marts["tool"], marts["subkind"]) == ("task", "airflow", "task_group")
        assert marts["files"] == [{"path": DAILY, "status": "modified", "role": "definition"}]
        assert marts["status"] == "modified" and marts["owner"] == "data-platform"
        assert marts["columns"]["state"] == "not_compared"
        assert marts["columns"]["reason"] == "a change to Airflow's files is followed as a whole"
        assert result["otherFiles"] == [] and result["summary"]["changedNodes"] == 3

    def test_a_changed_task_says_what_it_runs_follows_and_loads(self, shop):
        root, graph = shop
        result = review(root, changed(DAILY, "dags/ingest.py"), graph=graph)
        nodes = by_id(result["changedNodes"])
        marts = nodes["airflow:daily_marts.marts"]["pipeline"]
        assert marts["pipeline"] == "daily_marts" and marts["how"] == ["dbt, through Cosmos"]
        assert marts["runs"] == ["customer_revenue", "order_counts", "orders", "revenue_tiers"]
        assert "marts.orders.run" in marts["tasks"] and marts["loads"] == []
        assert nodes["airflow:daily_marts.notify_finance"]["pipeline"]["after"] == ["marts"]
        assert nodes["airflow:ingest.load_orders"]["pipeline"]["loads"] == ["raw_orders"]
        dag = nodes["airflow:daily_marts"]["pipeline"]
        assert (dag["runs"], dag["after"], dag["loads"]) == ([], [], [])

    def test_a_task_reached_both_ways_has_what_it_runs_from_both(self, tmp_path):
        """LP-60p: renaming orders.order_total, column lineage reaches ``marts`` through the
        models that read that column, and the model-level fallback through order_counts, which
        reads orders but not it. Its row has both, and the task Cosmos renders for each."""
        root = copy_impact_shop(tmp_path / "impact_shop", bi=True)
        apply_rename(root)
        graph = graph_of(root)
        link_readers(graph, root)
        impacted = by_id(review(root, changed(ORDERS_SQL, ORDERS_YML), graph=graph)["impacted"])
        marts = impacted["airflow:daily_marts.marts"]
        runs = ["customer_revenue", "order_counts", "orders", "revenue_tiers"]
        assert marts["pipeline"]["runs"] == runs
        assert "marts.order_counts_run" in marts["pipeline"]["tasks"]
        # A task that reads a changed column, and runs after one reached at model level
        export = impacted["airflow:operations.export_orders"]["pipeline"]
        assert (export["runs"], export["after"]) == (["orders"], ["refresh_counts"])

    def test_what_is_below_a_changed_task_is_impacted_and_the_task_is_not(self, shop):
        root, graph = shop
        result = review(root, changed(DAILY, "dags/ingest.py"), graph=graph)
        impacted = by_id(result["impacted"])
        # What load_orders loads, and everything below it
        assert {"source.impact_shop.shop.raw_orders", f"{S}.stg_orders", f"{S}.orders"} <= set(
            impacted
        )
        assert impacted["source.impact_shop.shop.raw_orders"]["reach"] == "model"
        # A task that changed itself is listed as changed, not again as impacted
        assert "airflow:daily_marts.notify_finance" not in impacted
        assert "airflow:operations.export_orders" in impacted

    def test_a_changed_lookml_view_lists_the_view_and_the_explore_below_it(self, shop):
        root, graph = shop
        result = review(root, changed(ORDERS_VIEW), graph=graph)
        [view] = result["changedNodes"]
        assert (view["id"], view["kind"], view["tool"]) == (
            "looker:view.orders",
            "consumer",
            "looker",
        )
        assert view["pipeline"] is None and view["subkind"] == "view"
        assert "looker:explore.shop.orders" in by_id(result["impacted"])

    def test_a_changed_tmdl_table_lists_the_table_and_what_reads_it(self, shop):
        root, graph = shop
        result = review(root, changed(ORDERS_TABLE), graph=graph)
        assert [n["id"] for n in result["changedNodes"]] == ["powerbi:table.Shop/Orders"]
        assert {
            "powerbi:model.Shop",
            "powerbi:page.Shop/a1b2c3d4e5f6a7b8c9d0",
            "powerbi:page.Shop/f0e9d8c7b6a5f4e3d2c1",
        } <= set(by_id(result["impacted"]))

    def test_a_models_yaml_is_dbt_s_alone(self, shop):
        """It also defines a Lightdash table, which the model's change reaches anyway."""
        root, graph = shop
        assert "lightdash:table.orders" in [n.id for n in graph.nodes_for_file(ORDERS_YML)]
        result = review(root, changed(ORDERS_YML), graph=graph)
        assert [n["id"] for n in result["changedNodes"]] == [f"{S}.orders"]

    def test_a_renamed_dag_file_maps_through_where_it_was_until_it_is_read_again(self, shop):
        root, graph = shop
        moved = [ChangedFile("dags/marts.py", FileStatus.RENAMED, DAILY)]
        nodes = review(root, moved, graph=graph)["changedNodes"]
        assert {n["id"] for n in nodes} >= {"airflow:daily_marts.marts"}
        assert {n["status"] for n in nodes} == {"renamed"}

    def test_a_baseline_manifest_is_never_asked_for_a_readers_node(self, shop):
        root, graph = shop
        assert baseline_inputs(graph, changed(DAILY), read_project(root)) == ([], [DAILY])


class TestFilesBesideTheProject:
    """A project in a folder of the workspace, with its DAG files beside it (U3)."""

    @pytest.fixture
    def mono(self, tmp_path):
        project = copy_impact_shop(tmp_path / "mono" / "analytics")
        shutil.move(project / "dags", tmp_path / "mono" / "dags")
        dag = tmp_path / "mono" / "dags" / "daily_marts.py"
        text = dag.read_text(encoding="utf-8")
        dag.write_text(text.replace("parent.parent\n", 'parent.parent / "analytics"\n'), "utf-8")
        graph = graph_of(project)
        workspace = tmp_path / "mono"
        reader = READERS["airflow"]
        reader.link(graph, reader.read(project, workspace, list(reader.default_paths), None))
        return project, graph

    def test_a_dag_file_beside_the_project_lists_its_tasks(self, mono):
        project, graph = mono
        result = review(project, changed(f"../{DAILY}"), graph=graph)
        marts = by_id(result["changedNodes"])["airflow:daily_marts.marts"]
        assert marts["files"][0]["path"] == f"../{DAILY}"
        assert "orders" in marts["pipeline"]["runs"]

    @pytest.mark.parametrize("path", ["../README.md", "../macros/helper.sql", "../dbt_project.yml"])
    def test_any_other_file_beside_it_is_another_file_never_a_dbt_one(self, mono, path):
        """However the project's folders are set: macro-paths of . holds every file in it."""
        project, graph = mono
        (project / "dbt_project.yml").write_text(
            (project / "dbt_project.yml").read_text(encoding="utf-8") + 'macro-paths: ["."]\n',
            encoding="utf-8",
        )
        assert read_project(project).paths["macro-paths"] == (".",)
        result = review(project, changed(path), graph=graph)
        assert result["otherFiles"] == [{"path": path, "status": "modified"}]
        assert result["unknowns"] == [] and result["changedNodes"] == []


@pytest.fixture
def upstream_shop(tmp_path):
    """impact-shop with what loads its sources: its DAG files, among them an Airflow 3 asset, its
    dlt pipeline, its Meltano project and its OpenLineage files (task 11.7), every reader's read
    of them linked."""
    root = copy_impact_shop(tmp_path / "impact_shop", dlt=True, meltano=True, openlineage=True)
    graph = graph_of(root)
    link_readers(graph, root)
    return root, graph


DLT_FILE = "load/shop.py"
MELTANO_FILE = "meltano/meltano.yml"
SOURCE = "source.impact_shop.shop"
SPARK = "openlineage:spark/customer_load"


class TestFilesUpstreamOfDbt:
    """Phase 11's exit (design_next_phase section 6.7): a changed dlt or Meltano file in the same
    repository is reviewed through to the dbt models below it, and everything after them. Its
    loaders are listed under Upstream, with what each loads (section 7.5, item 5; LP-256.7)."""

    def test_a_changed_dlt_pipeline_reaches_the_sources_it_loads_and_the_models_below(
        self, upstream_shop
    ):
        root, graph = upstream_shop
        result = review(root, changed(DLT_FILE), graph=graph)
        nodes = by_id(result["changedNodes"])
        assert set(nodes) == {"dlt:shop", "dlt:shop.raw_orders", "dlt:shop.raw_customers"} | {
            "dlt:shop.dbt:impact_shop"
        }
        orders = nodes["dlt:shop.raw_orders"]
        assert (orders["kind"], orders["tool"], orders["subkind"]) == ("task", "dlt", "resource")
        assert orders["files"] == [{"path": DLT_FILE, "status": "modified", "role": "definition"}]
        assert orders["pipeline"]["loads"] == ["raw_orders"]
        impacted = by_id(result["impacted"])
        # The sources it loads, their staging models, the mart and what is after them
        assert {f"{SOURCE}.raw_orders", f"{SOURCE}.raw_customers"} <= set(impacted)
        assert {f"{S}.stg_orders", f"{S}.stg_customers", f"{S}.orders"} <= set(impacted)
        assert {f"{S}.customer_revenue", "exposure.impact_shop.revenue_dashboard"} <= set(impacted)
        assert "airflow:daily_marts.marts" in impacted
        assert impacted[f"{SOURCE}.raw_orders"]["via"][0]["source"] == "dlt:shop.raw_orders"
        assert impacted[f"{S}.orders"]["reach"] == "model"
        assert result["otherFiles"] == [] and result["summary"]["changedNodes"] == 4
        # Upstream, each of its resources with the source it loads
        rows = by_id(result["upstream"])
        assert {node: row["pipeline"]["loads"] for node, row in rows.items()} == {
            "dlt:shop.raw_customers": ["raw_customers"],
            "dlt:shop.raw_orders": ["raw_orders"],
        }
        row = rows["dlt:shop.raw_orders"]
        assert (row["tool"], row["confidence"], row["origins"]) == (
            "dlt",
            "inferred",
            ["dlt_static"],
        )
        assert row["via"] == [
            {
                "source": f"{SOURCE}.raw_orders",
                "target": "dlt:shop.raw_orders",
                "confidence": "inferred",
                "origins": ["dlt_static"],
            }
        ]
        markdown = result["markdown"]
        assert " · 2 upstream · " in markdown
        assert "### Upstream\n\n#### dlt (2 tasks in 1 pipeline)\n" in markdown
        assert (
            "| `shop` | `raw_orders` | loads `raw_orders` | inferred | dlt pipeline code "
            "`load/shop.py` | No owner |"
        ) in markdown
        assert "| `stg_orders` | Model level: " in markdown

    def test_a_changed_meltano_project_reaches_the_sources_it_loads_and_the_models_below(
        self, upstream_shop
    ):
        root, graph = upstream_shop
        result = review(root, changed(MELTANO_FILE), graph=graph)
        block = "meltano:meltano/job/daily.tap-csv-to-target-duckdb"
        nodes = by_id(result["changedNodes"])
        assert set(nodes) == {
            "meltano:meltano/job/daily",
            block,
            "meltano:meltano/job/daily.dbt-duckdb:build",
        }
        assert nodes[block]["files"] == [
            {"path": MELTANO_FILE, "status": "modified", "role": "definition"}
        ]
        impacted = by_id(result["impacted"])
        assert {f"{SOURCE}.raw_orders", f"{SOURCE}.raw_customers"} <= set(impacted)
        assert {f"{S}.stg_orders", f"{S}.stg_customers", f"{S}.orders"} <= set(impacted)
        assert {f"{S}.customer_revenue", f"{S}.revenue_tiers"} <= set(impacted)
        assert impacted[f"{SOURCE}.raw_customers"]["via"][0]["source"] == block
        # Its dbt utility's command changed with it, so it is listed as changed, not impacted
        assert "meltano:meltano/job/daily.dbt-duckdb:build" not in impacted
        [row] = result["upstream"]
        assert (row["id"], row["tool"], row["subkind"]) == (block, "meltano", "extract_load")
        assert row["pipeline"]["loads"] == ["raw_customers", "raw_orders"]
        assert row["confidence"] == "inferred" and row["origins"] == ["meltano"]
        assert row["pipeline"]["cron"] == "@daily"
        markdown = result["markdown"]
        assert "### Upstream\n\n#### Meltano (1 task in 1 pipeline)\n" in markdown
        assert (
            "| `meltano/job/daily` | `tap-csv-to-target-duckdb` | loads `raw_customers`, "
            "`raw_orders`; cron `@daily` | inferred | Meltano project `meltano/meltano.yml`"
        ) in markdown

    def test_a_changed_lock_file_is_the_meltano_project_s_change(self, upstream_shop):
        """What the loader's lock file says decides each stream's table (D-ag)."""
        root, graph = upstream_shop
        lock = "meltano/plugins/loaders/target-duckdb--meltanolabs.lock"
        result = review(root, changed(lock), graph=graph)
        assert [n["id"] for n in result["upstream"]] == [
            "meltano:meltano/job/daily.tap-csv-to-target-duckdb"
        ]
        assert f"{S}.stg_customers" in by_id(result["impacted"])

    @pytest.mark.parametrize(
        "path, loaders, reached",
        [
            # An Airflow 3 asset in a task's outlets, and a task whose SQL fills a table, which an
            # OpenLineage run of it shows too (D-ai)
            (
                "dags/ingest.py",
                {
                    "airflow:ingest.load_customers": ["raw_customers"],
                    "airflow:ingest.load_orders": ["raw_orders"],
                },
                f"{S}.stg_customers",
            ),
            # A Spark job's run, which wrote a file whose symlink is the source's table
            (
                "openlineage/spark.jsonl",
                {f"{SPARK}.execute_insert_into_hadoop_fs_relation_command": ["raw_customers"]},
                f"{S}.stg_customers",
            ),
        ],
    )
    def test_the_same_for_every_reader_of_what_loads_dbt(
        self, upstream_shop, path, loaders, reached
    ):
        root, graph = upstream_shop
        result = review(root, changed(path), graph=graph)
        assert {n["id"]: n["pipeline"]["loads"] for n in result["upstream"]} == loaders
        assert reached in by_id(result["impacted"])
        assert "### Upstream" in result["markdown"]

    def test_an_airflow_assets_link_and_an_openlineage_run_are_their_evidence(self, upstream_shop):
        root, graph = upstream_shop
        rows = by_id(review(root, changed("dags/ingest.py"), graph=graph)["upstream"])
        asset = rows["airflow:ingest.load_customers"]
        assert (asset["confidence"], asset["origins"], asset["owner"]) == (
            "inferred",
            ["dag_static"],
            "ingest-eng",
        )
        # Its SQL is a heuristic match; the run shows the data flowed (D-11)
        run = rows["airflow:ingest.load_orders"]
        assert (run["confidence"], run["origins"]) == ("observed", ["dag_static", "openlineage"])

    def test_a_job_that_only_reads_dbt_is_not_upstream(self, upstream_shop):
        root, graph = upstream_shop
        result = review(root, changed("exports/orders.openlineage.json"), graph=graph)
        assert {n["id"] for n in result["changedNodes"]} == {
            "openlineage:finance/export_orders",
            "openlineage:finance/export_orders.export_orders",
        }
        assert result["upstream"] == [] and "### Upstream" not in result["markdown"]


class TestColumnComparison:
    def test_a_file_changed_since_the_manifest_is_never_compared(self, root):
        # The change is not in the compiled SQL yet, so comparing would find nothing changed
        apply_rename(root, recompile=False)
        result = review(root, changed(ORDERS_SQL))
        columns = result["changedNodes"][0]["columns"]
        assert columns["state"] == "unknown" and columns["stale"] is True
        assert "run dbt compile" in columns["reason"]
        assert result["summary"]["staleNodes"] == 1
        assert unknowns_of(result, f"{S}.orders")[0]["reference"] == "column changes"
        # Nothing is lost: everything below is reached at model level
        hit = by_id(result["impacted"])[f"{S}.customer_revenue"]
        assert hit["reach"] == "model" and hit["confidence"] == "inferred"
        assert "changed columns are not known" in hit["reason"]

    def test_trailing_whitespace_does_not_make_a_file_stale(self, root):
        path = root / ORDERS_SQL
        path.write_text(path.read_text() + "\n\n  \n")
        assert review(root, changed(ORDERS_SQL))["changedNodes"][0]["columns"]["state"] == "known"

    def test_a_windows_checkout_of_the_same_text_is_not_stale(self, root):
        # git on Windows checks files out with CRLF; this manifest was written where they are LF
        apply_rename(root)
        path = root / ORDERS_SQL
        path.write_bytes(path.read_bytes().replace(b"\r\n", b"\n").replace(b"\n", b"\r\n"))
        assert b"\r\n" in path.read_bytes()
        columns = review(root, changed(ORDERS_SQL))["changedNodes"][0]["columns"]
        assert columns["state"] == "known" and columns["stale"] is False
        assert columns["removed"] == ["order_total"] and columns["added"] == ["total_usd"]

    def test_a_manifest_written_on_windows_is_not_stale_for_a_unix_checkout(self, root):
        apply_rename(root)
        manifest = root / "target" / "manifest.json"
        data = json.loads(manifest.read_bytes())
        node = data["nodes"][f"{S}.orders"]
        node["raw_code"] = node["raw_code"].replace("\r\n", "\n").replace("\n", "\r\n")
        manifest.write_text(json.dumps(data))
        path = root / ORDERS_SQL
        path.write_bytes(path.read_bytes().replace(b"\r\n", b"\n"))
        columns = review(root, changed(ORDERS_SQL))["changedNodes"][0]["columns"]
        assert columns["state"] == "known" and columns["stale"] is False

    def test_a_real_edit_is_stale_whatever_its_line_endings(self, root):
        apply_rename(root)
        path = root / ORDERS_SQL
        text = path.read_bytes().replace(b"\r\n", b"\n").replace(b"total_usd", b"total_eur")
        path.write_bytes(text.replace(b"\n", b"\r\n"))
        columns = review(root, changed(ORDERS_SQL))["changedNodes"][0]["columns"]
        assert columns["state"] == "unknown" and columns["stale"] is True

    def test_no_column_change_is_said_and_impact_is_still_listed(self, root):
        result = review(root, changed(ORDERS_SQL))
        columns = result["changedNodes"][0]["columns"]
        assert (columns["state"], columns["removed"], columns["added"]) == ("known", [], [])
        hit = by_id(result["impacted"])[f"{S}.customer_revenue"]
        assert hit["reach"] == "model"

    def test_the_baseline_manifest_is_preferred_to_the_catalog(self, root, tmp_path):
        apply_rename(root)
        path = tmp_path / "state" / "manifest.json"
        path.parent.mkdir()
        shutil.copy(IMPACT_SHOP / "target" / "manifest.json", path)
        graph = graph_of(root)
        files = changed(ORDERS_SQL)
        nodes, paths = baseline_inputs(graph, files, read_project(root))
        assert nodes == [f"{S}.orders"]
        baseline = load_baseline_manifest(path, nodes, paths)
        assert baseline.error is None
        result = review(root, files, graph=graph, baseline=baseline)
        columns = result["changedNodes"][0]["columns"]
        assert columns["baseline"] == "baseline_manifest"
        assert columns["removed"] == ["order_total"] and columns["added"] == ["total_usd"]
        assert CATALOG_NOTE not in result["notes"]
        recorded = result["artifacts"]["baselineManifest"]
        assert recorded["name"] == "manifest.json" and recorded["sha256"]

    def test_the_baseline_manifest_works_with_no_catalog_at_all(self, root, tmp_path):
        # A developer who ran dbt compile but never dbt docs generate
        apply_rename(root)
        (root / "target" / "catalog.json").unlink()
        path = tmp_path / "manifest.json"
        shutil.copy(IMPACT_SHOP / "target" / "manifest.json", path)
        baseline = load_baseline_manifest(path, [f"{S}.orders"])
        result = review(root, changed(ORDERS_SQL), baseline=baseline)
        columns = result["changedNodes"][0]["columns"]
        assert columns["removed"] == ["order_total"] and columns["added"] == ["total_usd"]
        # No column lineage without a catalog, so downstream is at model level
        assert by_id(result["impacted"])[f"{S}.customer_revenue"]["reach"] == "model"

    def test_a_node_the_baseline_does_not_have_is_all_new(self, root, tmp_path):
        apply_rename(root)
        baseline = ManifestBaseline(name="manifest.json")  # read fine, and has no such node
        columns = review(root, changed(ORDERS_SQL), baseline=baseline)["changedNodes"][0]["columns"]
        assert columns["baseline"] == "baseline_manifest"
        assert columns["removed"] == [] and "total_usd" in columns["added"]

    def test_a_baseline_with_no_compiled_sql_falls_back_to_the_catalog_and_says_so(
        self, root, tmp_path
    ):
        apply_rename(root)
        data = json.loads((IMPACT_SHOP / "target" / "manifest.json").read_bytes())
        for node in data["nodes"].values():
            node.pop("compiled_code", None)
        path = tmp_path / "manifest.json"
        path.write_text(json.dumps(data))
        baseline = load_baseline_manifest(path, [f"{S}.orders"])
        columns = review(root, changed(ORDERS_SQL), baseline=baseline)["changedNodes"][0]["columns"]
        assert columns["baseline"] == "catalog" and columns["removed"] == ["order_total"]
        assert "no compiled SQL" in columns["reason"]

    def test_a_baseline_that_cannot_be_read_falls_back_and_is_reported(self, root, tmp_path):
        apply_rename(root)
        baseline = load_baseline_manifest(tmp_path / "missing.json", [f"{S}.orders"])
        result = review(root, changed(ORDERS_SQL), baseline=baseline)
        assert result["changedNodes"][0]["columns"]["baseline"] == "catalog"
        said = unknowns_of(result, "missing.json")
        assert said[0]["reference"] == "baseline manifest" and "no file at" in said[0]["reason"]

    def test_no_baseline_at_all_marks_columns_unknown(self, root):
        apply_rename(root)
        (root / "target" / "catalog.json").unlink()
        data = json.loads((root / "target" / "manifest.json").read_bytes())
        columns = review(root, changed(ORDERS_SQL))["changedNodes"][0]["columns"]
        assert data["nodes"][f"{S}.orders"]["compiled_code"]
        assert columns["state"] == "unknown" and columns["baseline"] == "none"
        assert "lineagePilot.baseline.manifestPath" in columns["reason"]

    def test_a_new_file_needs_no_baseline(self, root):
        apply_rename(root)
        (root / "target" / "catalog.json").unlink()
        result = review(root, changed(ORDERS_SQL, status=FileStatus.UNTRACKED))
        columns = result["changedNodes"][0]["columns"]
        assert columns["state"] == "known" and "total_usd" in columns["added"]
        assert columns["reason"] == "a new file"

    def test_a_removed_column_that_has_left_the_graph_falls_back_to_model_level(self, root):
        # The catalog was regenerated after the rename, so the old name is gone from the graph
        apply_rename(root)
        graph = graph_of(root)
        files = changed(ORDERS_SQL)
        baseline = ManifestBaseline(name="prod.json")
        baseline.nodes[f"{S}.orders"] = _baseline_node(columns=("order_id", "no_longer_anywhere"))
        result = review(root, files, graph=graph, baseline=baseline)
        assert result["changedNodes"][0]["columns"]["removed"] == ["no_longer_anywhere"]
        assert by_id(result["impacted"])[f"{S}.customer_revenue"]["reach"] == "model"

    def test_a_changed_type_is_a_changed_column(self, root):
        graph = graph_of(root)
        current = graph.columns[f"{S}.orders#order_total"].data_type
        assert current
        baseline = ManifestBaseline(name="prod.json")
        names = tuple(graph.output_columns[f"{S}.orders"])
        baseline.nodes[f"{S}.orders"] = _baseline_node(
            columns=names, types={"order_total": "VARCHAR", "order_id": "NOT-CHECKED-WITH-CASE"}
        )
        graph.columns[f"{S}.orders#order_id"].data_type = "not-checked-with-case"
        result = review(root, changed(ORDERS_SQL), graph=graph, baseline=baseline)
        columns = result["changedNodes"][0]["columns"]
        assert columns["typeChanged"] == [
            {"name": "order_total", "before": "VARCHAR", "after": current}
        ]
        assert by_id(result["impacted"])[f"{S}.customer_revenue"]["reach"] == "column"

    @pytest.mark.parametrize(
        ("mutate", "reason"),
        [
            (lambda n: setattr(n, "kind", NodeKind.SEED), "a seed has no compiled SQL"),
            (lambda n: setattr(n, "source_sha256", None), "no source text to check"),
        ],
    )
    def test_what_cannot_be_compared_is_unknown(self, root, mutate, reason):
        graph = graph_of(root)
        mutate(graph.nodes[f"{S}.orders"])
        columns = review(root, changed(ORDERS_SQL), graph=graph)["changedNodes"][0]["columns"]
        assert columns["state"] == "unknown" and reason in columns["reason"]

    def test_an_unparseable_changed_model_says_why_its_columns_are_unknown(self, root):
        path = "models/marts/broken_report.sql"
        columns = review(root, changed(path))["changedNodes"][0]["columns"]
        assert columns["state"] == "unknown" and "could not be parsed" in columns["reason"]

    def test_a_file_that_cannot_be_read_is_unknown(self, root):
        (root / ORDERS_SQL).write_bytes(b"\xff\xfe not utf-8")
        columns = review(root, changed(ORDERS_SQL))["changedNodes"][0]["columns"]
        assert columns["state"] == "unknown" and "cannot be read" in columns["reason"]

    @pytest.mark.skipif(sys.platform == "win32", reason="POSIX devices and symlinks")
    @pytest.mark.parametrize("target", ["/dev/zero", "/etc/hosts"])
    def test_a_symlink_out_of_the_project_is_never_read(self, root, target):
        # /dev/zero reports size 0 and never ends: reading it would hang the language server
        path = root / ORDERS_SQL
        path.unlink()
        path.symlink_to(target)
        columns = review(root, changed(ORDERS_SQL))["changedNodes"][0]["columns"]
        assert columns["state"] == "unknown"
        assert "not a regular file inside the project" in columns["reason"]

    def test_a_huge_file_is_not_read(self, root, monkeypatch):
        monkeypatch.setattr("lineagepilot_core.analysis.review.MAX_SOURCE_BYTES", 10)
        columns = review(root, changed(ORDERS_SQL))["changedNodes"][0]["columns"]
        assert "too large" in columns["reason"]


class TestBaselineFromDeletedFiles:
    def test_a_model_gone_from_the_manifest_is_named_by_the_baseline(self, root, tmp_path):
        # Deleted and recompiled: only the baseline still knows the file defined a model
        data = json.loads((root / "target" / "manifest.json").read_bytes())
        gone = "models/marts/order_counts.sql"
        path = tmp_path / "manifest.json"
        path.write_text(json.dumps(data))
        del data["nodes"][f"{S}.order_counts"]
        data["parent_map"].pop(f"{S}.order_counts")
        data["child_map"].pop(f"{S}.order_counts")
        data["child_map"][f"{S}.orders"].remove(f"{S}.order_counts")
        (root / "target" / "manifest.json").write_text(json.dumps(data))
        (root / gone).unlink()

        graph = graph_of(root)
        files = changed(gone, status=FileStatus.DELETED)
        nodes, paths = baseline_inputs(graph, files, read_project(root))
        assert nodes == [] and paths == [gone]
        baseline = load_baseline_manifest(path, nodes, paths)
        assert baseline.files == {gone: [f"{S}.order_counts"]}
        result = review(root, files, graph=graph, baseline=baseline)
        node = result["changedNodes"][0]
        assert node["id"] == f"{S}.order_counts" and node["status"] == "deleted"
        assert node["owner"] == "operations" and result["impacted"] == []
        assert unknowns_of(result, gone) == []


class TestManifestBaselineFile:
    def test_it_survives_the_trip_from_the_indexer_process(self):
        baseline = load_baseline_manifest(
            IMPACT_SHOP / "target" / "manifest.json", [f"{S}.orders", f"{S}.not_there"]
        )
        assert set(baseline.nodes) == {f"{S}.orders"}
        node = baseline.nodes[f"{S}.orders"]
        assert node.columns == ("order_id", "customer_id", "order_total", "ordered_at")
        assert node.owner == "finance-data" and node.types  # catalog.json beside it
        # What comparing how its columns are computed needs (LP-85e)
        assert "amount_usd as order_total" in node.sql and node.settings
        assert node.relations["impact_shop.main.stg_orders"] == f"{S}.stg_orders"
        assert node.relations[".main.orders"] == f"{S}.orders"
        through = ManifestBaseline.from_json(json.loads(json.dumps(baseline.to_json())))
        assert through == baseline

    def test_a_baseline_written_before_it_kept_sql_is_read(self):
        baseline = load_baseline_manifest(IMPACT_SHOP / "target" / "manifest.json", [f"{S}.orders"])
        data = baseline.to_json()
        for key in ("sql", "settings", "relations"):
            del data["nodes"][f"{S}.orders"][key]
        node = ManifestBaseline.from_json(data).nodes[f"{S}.orders"]
        assert (node.sql, node.settings, node.relations) == (None, None, {})

    def test_it_uses_no_catalog_when_none_is_beside_it(self, tmp_path):
        path = tmp_path / "manifest.json"
        shutil.copy(RENAME / "target" / "manifest.json", path)
        baseline = load_baseline_manifest(path, [f"{S}.orders"])
        assert baseline.nodes[f"{S}.orders"].columns[2] == "total_usd"

    def test_a_star_it_cannot_expand_says_so(self, tmp_path):
        data = json.loads((IMPACT_SHOP / "target" / "manifest.json").read_bytes())
        data["nodes"][f"{S}.orders"]["compiled_code"] = 'select * from "impact_shop"."main"."x"'
        path = tmp_path / "manifest.json"
        path.write_text(json.dumps(data))
        node = load_baseline_manifest(path, [f"{S}.orders"]).nodes[f"{S}.orders"]
        assert node.columns is None and "could not be expanded" in node.reason

    def test_a_manifest_that_is_too_large_is_refused(self):
        path = IMPACT_SHOP / "target" / "manifest.json"
        baseline = load_baseline_manifest(path, [], max_artifact_bytes=10)
        assert "over the" in baseline.error and baseline.nodes == {}

    def test_a_manifest_that_cannot_be_trusted_is_reported(self, tmp_path):
        path = tmp_path / "manifest.json"
        path.write_text("{ not json")
        baseline = load_baseline_manifest(path, [])
        assert "cannot be trusted" in baseline.error

    def test_a_path_that_cannot_be_read_is_reported(self, tmp_path):
        baseline = load_baseline_manifest(tmp_path / ("x" * 5000), [])
        assert baseline.error


ORDERS_COMPILED = (IMPACT_SHOP / "target" / "manifest.json", f"{S}.orders")


def recompiled(root, compiled, raw=None, config=None, written=None):
    """The developer edits orders.sql and runs dbt compile: the model's file, the compiled file
    dbt writes, unless ``written`` says otherwise, and the manifest."""
    manifest = root / "target" / "manifest.json"
    data = json.loads(manifest.read_bytes())
    node = data["nodes"][f"{S}.orders"]
    raw = raw or node["raw_code"] + "\n-- reviewed\n"
    node["raw_code"], node["compiled_code"] = raw, compiled
    node["config"].update(config or {})
    manifest.write_text(json.dumps(data))
    (root / ORDERS_SQL).write_text(raw)
    if written is not False:
        path = root / node["compiled_path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(compiled if written is None else written)


def original_sql():
    path, node_id = ORDERS_COMPILED
    return json.loads(path.read_bytes())["nodes"][node_id]["compiled_code"]


@pytest.fixture
def against_baseline(root, tmp_path):
    """The review of orders.sql against the manifest of main, before the change (LP-85e)."""
    path = tmp_path / "state" / "manifest.json"
    path.parent.mkdir()
    shutil.copy(IMPACT_SHOP / "target" / "manifest.json", path)

    def run():
        graph = graph_of(root)
        files = changed(ORDERS_SQL)
        nodes, paths = baseline_inputs(graph, files, read_project(root))
        baseline = load_baseline_manifest(path, nodes, paths)
        result = review(root, files, graph=graph, baseline=baseline)
        return result, result["changedNodes"][0]["columns"], by_id(result["impacted"])

    return run


class TestHowColumnsAreComputed:
    """A model whose columns are the baseline's: how its SQL computes each (LP-85e)."""

    def test_the_same_query_is_no_change_to_follow(self, root, against_baseline):
        recompiled(root, "-- by dbt\n" + original_sql().replace("\n    ", " "))
        result, columns, impacted = against_baseline()
        assert columns["state"] == "known" and columns["baseline"] == "baseline_manifest"
        assert "nothing below it is listed for its SQL" in columns["reason"]
        assert f"{S}.customer_revenue" not in impacted and f"{S}.order_counts" not in impacted
        assert not [u for u in result["unknowns"] if u["reference"] == "column changes"]

    def test_only_what_reads_a_column_computed_differently_is_listed(self, root, against_baseline):
        recompiled(root, original_sql().replace("amount_usd as", "amount_usd * 100 as"))
        _, columns, impacted = against_baseline()
        assert "computes order_total differently" in columns["reason"]
        hit = impacted[f"{S}.customer_revenue"]
        assert hit["reach"] == "column"
        # order_counts reads orders, but not order_total
        assert f"{S}.order_counts" not in impacted
        # Nor does revenue_tiers come at model level: lifetime_value is followed down to it
        assert impacted[f"{S}.revenue_tiers"]["reach"] == "column"

    def test_a_filter_may_change_every_column(self, root, against_baseline):
        recompiled(root, original_sql() + "\nwhere amount_usd > 0")
        _, columns, impacted = against_baseline()
        assert columns["reason"] == (
            "Each of its columns may be computed differently: what it reads, joins, filters, "
            "groups or orders changed."
        )
        assert impacted[f"{S}.order_counts"]["reach"] == "model"

    def test_settings_that_change_what_it_builds_are_followed_as_before(
        self, root, against_baseline
    ):
        recompiled(root, original_sql(), config={"materialized": "incremental"})
        _, columns, impacted = against_baseline()
        assert columns["reason"] is None
        assert impacted[f"{S}.order_counts"]["reach"] == "model"

    def test_settings_that_only_document_it_are_not(self, root, against_baseline):
        recompiled(root, original_sql(), config={"tags": ["finance"], "meta": {"x": 1}})
        _, columns, impacted = against_baseline()
        assert "nothing below it is listed" in columns["reason"]
        assert f"{S}.order_counts" not in impacted

    @pytest.mark.parametrize("written", [False, "select 1 as order_id"])
    def test_without_the_compiled_file_the_manifest_has_it_is_followed_as_before(
        self, root, against_baseline, written
    ):
        # Not there, or left by an earlier compile: the manifest's compiled SQL is another
        recompiled(root, original_sql(), written=written)
        _, columns, impacted = against_baseline()
        assert columns["reason"] is None
        assert impacted[f"{S}.order_counts"]["reach"] == "model"

    def test_a_compiled_file_outside_the_project_is_not_read(self, root, against_baseline):
        recompiled(root, original_sql())
        manifest = root / "target" / "manifest.json"
        data = json.loads(manifest.read_bytes())
        data["nodes"][f"{S}.orders"]["compiled_path"] = "../elsewhere/orders.sql"
        manifest.write_text(json.dumps(data))
        _, columns, impacted = against_baseline()
        assert columns["reason"] is None and impacted[f"{S}.order_counts"]["reach"] == "model"

    def test_columns_added_are_followed_as_before(self, root, against_baseline):
        # A column added may be read by a * below
        apply_rename(root)
        _, columns, impacted = against_baseline()
        assert columns["added"] == ["total_usd"]
        assert impacted[f"{S}.order_counts"]["reach"] == "model"


class TestStages:
    def test_the_stage_is_recorded_with_a_note(self, root):
        assert COMPUTING_NOTE in review(root, [], column_stage="computing")["notes"]
        assert COLUMNS_OFF_NOTE in review(root, [], column_stage="off")["notes"]

    def test_a_status_callable_computes_on_demand(self, root):
        graph = graph_of(root)
        names = graph.output_columns.pop(f"{S}.orders")
        asked = []

        def on_demand(node_id):
            asked.append(node_id)
            graph.output_columns[f"{S}.orders"] = names
            return ColumnLineageStatus(LineageState.RESOLVED)

        result = review(root, changed(ORDERS_SQL), graph=graph, column_lineage=on_demand)
        assert asked[0] == f"{S}.orders"
        assert result["changedNodes"][0]["columns"]["state"] == "known"

    def test_with_no_output_columns_the_reason_is_given(self, root):
        graph = graph_of(root, column_lineage=False)
        columns = review(root, changed(ORDERS_SQL), graph=graph)["changedNodes"][0]["columns"]
        assert columns["state"] == "unknown"
        assert "column lineage has not reached it" in columns["reason"]

    def test_airflow_counts_as_analysed_once_the_graph_has_it(self, root):
        graph = graph_of(root)
        graph.airflow = AirflowSummary(analysed=True, dag_files=1)
        task = graph.add_node(Node("airflow:d.t", NodeKind.TASK, "t", owner="etl", tool="airflow"))
        graph.add_edge(
            EdgeKind.ORCHESTRATES,
            task.id,
            f"{S}.customer_revenue",
            Evidence(Origin.DAG_STATIC, Confidence.HEURISTIC),
        )
        result = review(root, changed(ORDERS_SQL), graph=graph)
        assert result["pipelines"][0]["analysed"] is True
        hit = by_id(result["impacted"])["airflow:d.t"]
        assert (
            hit["kind"] == "task" and hit["tool"] == "airflow" and hit["confidence"] == "heuristic"
        )
        assert hit["pipeline"]["tool"] == "airflow" and hit["pipeline"]["pipeline"] is None
        assert hit["pipeline"]["loads"] == [] and hit["pipeline"]["loadsMore"] == 0
        assert "airflow" not in hit and result["upstream"] == []
        assert [s["tool"] for s in result["pipelines"]] == ["airflow"]
        assert result["pipelines"][0]["files"] == 1 and result["consumers"] == []
        assert {"owner": "etl", "nodes": ["airflow:d.t"]} in result["owners"]

    def test_a_row_reached_more_than_one_way_lists_each_and_every_origin_once(self, root):
        """Most rows are reached one way, by an edge with one piece of evidence, which the row
        is built from directly (LP-6ny); these rows are built in full."""
        graph = graph_of(root)
        task = graph.add_node(Node("airflow:d.t", NodeKind.TASK, "t", tool="airflow"))
        guessed = Evidence(Origin.DAG_STATIC, Confidence.HEURISTIC)
        graph.add_edge(EdgeKind.ORCHESTRATES, task.id, f"{S}.order_counts", guessed)
        graph.add_edge(EdgeKind.ORCHESTRATES, task.id, f"{S}.customer_revenue", guessed)
        stated = Evidence(Origin.ANNOTATION, Confidence.DECLARED)
        graph.add_edge(EdgeKind.ORCHESTRATES, task.id, f"{S}.customer_revenue", stated)
        hit = by_id(review(root, changed(ORDERS_SQL), graph=graph)["impacted"])[task.id]
        assert hit["via"] == [  # in order of where each comes from
            {
                "source": f"{S}.customer_revenue",
                "target": task.id,
                "confidence": "declared",  # the edge's strongest evidence
                "origins": ["annotation", "dag_static"],
            },
            {
                "source": f"{S}.order_counts",
                "target": task.id,
                "confidence": "heuristic",
                "origins": ["dag_static"],
            },
        ]
        assert hit["origins"] == ["annotation", "dag_static"] and hit["viaMore"] == 0


def test_the_source_hash_means_the_same_on_dbt_core_and_fusion():
    # The check rests on raw_code. Fusion's checksum differs from the file's as Core's does, but
    # the two engines read the same customers.sql to the same raw_code
    hashes = {
        index_project(DBT_FIXTURES / name, manifest=DBT_FIXTURES / name / "manifest.json")
        .graph.nodes["model.pilot_shop.customers"]
        .source_sha256
        for name in ("pilot-1.12", "pilot-fusion-2.0")
    }
    assert len(hashes) == 1 and None not in hashes


def test_snapshots_have_no_source_text_to_check():
    graph = index_project(
        DBT_FIXTURES / "synth-24", manifest=DBT_FIXTURES / "synth-24" / "manifest.json"
    ).graph
    assert all(n.source_sha256 for n in graph.nodes.values() if n.kind is NodeKind.MODEL)
    assert not any(n.source_sha256 for n in graph.nodes.values() if n.kind is NodeKind.SEED)


def _baseline_node(columns=None, types=None):
    from lineagepilot_core.analysis.baseline import BaselineNode

    return BaselineNode(f"{S}.orders", "model", "orders", columns=columns, types=types or {})


def test_project_paths_are_kept_per_key(root):
    project = read_project(root)
    assert project.is_under("macros/x.sql", "macro-paths")
    assert not project.is_under("models/x.sql", "macro-paths")
    assert project.is_under("models/x.sql", "model-paths")
    assert not project.is_under("models/x.sql", "unknown-key")


def test_dbt_project_problems_are_notes_without_this_machines_folder(tmp_path):
    """LP-gi7: what dbt_project.yml could not give changes what the review follows."""
    from lineagepilot_core.analysis.review import _notes
    from lineagepilot_core.project import DbtProject

    problems = (f"no dbt_project.yml in {tmp_path}", "macro-paths is not a list; using ['macros']")
    project = DbtProject(tmp_path, "shop", "target", ("models",), problems)
    assert _notes(set(), "done", project) == [
        "no dbt_project.yml in the project's folder",
        "dbt_project.yml: macro-paths is not a list; using ['macros']",
    ]


# Upstream (LP-b1i, design_next_phase section 7.5, item 5)

SOURCES_YML = "models/staging/__sources.yml"
RAW_ORDERS = "source.impact_shop.shop.raw_orders"
LOADER = "airflow:ingest.load_orders"


def loader(graph, task_id=LOADER, target=RAW_ORDERS, confidence=Confidence.DECLARED, **fields):
    """A task that writes ``target``, as an annotation's ``produces:`` of a source does (U2)."""
    fields = {"owner": "platform", "tool": "airflow", "subkind": "task", **fields}
    node = graph.add_node(Node(task_id, NodeKind.TASK, task_id.rsplit(".", 1)[1], **fields))
    node.properties["dag"] = task_id.split(":", 1)[1].split(".", 1)[0]
    graph.add_edge(EdgeKind.LOADS, node.id, target, Evidence(Origin.ANNOTATION, confidence))
    return node


class TestUpstream:
    def test_a_changed_source_lists_what_loads_it(self, root):
        graph = graph_of(root)
        loader(graph)
        result = review(root, changed(SOURCES_YML), graph=graph)
        assert result["impacted"] == []
        [row] = result["upstream"]
        assert (row["id"], row["kind"], row["tool"], row["owner"]) == (
            LOADER,
            "task",
            "airflow",
            "platform",
        )
        # What it is known to do, not an assumed impact: not capped at inferred
        assert row["confidence"] == "declared" and row["reason"] is None
        assert row["via"] == [
            {
                "source": RAW_ORDERS,
                "target": LOADER,
                "confidence": "declared",
                "origins": ["annotation"],
            }
        ]
        detail = row["pipeline"]
        assert detail["pipeline"] == "ingest"
        assert (detail["loads"], detail["loadsMore"], detail["runs"], detail["after"]) == (
            ["raw_orders"],
            0,
            [],
            [],
        )
        assert all(LOADER not in group["nodes"] for group in result["owners"])
        assert "### Upstream" in result["markdown"]

    def test_a_task_that_loads_the_sources_table_is_listed(self, root):
        graph = graph_of(root)
        table = graph.nodes[RAW_ORDERS].relation_id
        assert table in graph.nodes
        loader(graph, target=table, confidence=Confidence.HEURISTIC)
        [row] = review(root, changed(SOURCES_YML), graph=graph)["upstream"]
        assert row["id"] == LOADER and row["pipeline"]["loads"] == ["raw_orders"]
        assert row["confidence"] == "heuristic"
        assert row["origins"] == ["annotation", "manifest"]

    def test_one_loader_of_two_changed_sources_is_one_row(self, root):
        graph = graph_of(root)
        task = loader(graph)
        graph.add_edge(
            EdgeKind.LOADS,
            task.id,
            "source.impact_shop.shop.raw_customers",
            Evidence(Origin.ANNOTATION, Confidence.HEURISTIC),
        )
        [row] = review(root, changed(SOURCES_YML), graph=graph)["upstream"]
        assert row["pipeline"]["loads"] == ["raw_customers", "raw_orders"]
        assert row["confidence"] == "declared"  # the strongest of its two
        assert [v["source"] for v in row["via"]] == [
            "source.impact_shop.shop.raw_customers",
            RAW_ORDERS,
        ]

    def test_what_a_loader_waits_for_is_not_listed(self, root):
        """The path upstream ends at the loader (LP-5d3)."""
        graph = graph_of(root)
        loader(graph)
        before = graph.add_node(
            Node("airflow:ingest.extract", NodeKind.TASK, "extract", tool="airflow")
        )
        graph.add_edge(
            EdgeKind.TASK_DEPENDS_ON,
            before.id,
            LOADER,
            Evidence(Origin.DAG_STATIC, Confidence.DECLARED),
        )
        graph.add_edge(
            EdgeKind.ORCHESTRATES,
            before.id,
            f"{S}.orders",
            Evidence(Origin.DAG_STATIC, Confidence.HEURISTIC),
        )
        result = review(root, changed(SOURCES_YML), graph=graph)
        assert [row["id"] for row in result["upstream"]] == [LOADER]

    def test_a_change_to_no_source_lists_nothing_upstream(self, root):
        graph = graph_of(root)
        loader(graph)
        result = review(root, changed(ORDERS_SQL), graph=graph)
        assert result["upstream"] == []
        assert "### Upstream" not in result["markdown"]

    def test_a_changed_source_nothing_loads_says_so(self, root):
        result = review(root, changed(SOURCES_YML))
        assert result["upstream"] == []
        assert "### Upstream\n\nNo task read loads a changed source.\n" in result["markdown"]

    def test_a_changed_loader_is_listed_with_what_it_loads(self, root):
        """An ingestion file's change is upstream of dbt (design_next_phase section 6.7): its row
        is the one a change to the source would give it, and it is listed as changed too."""
        graph = graph_of(root)
        loader(graph, file_path="../ingest/load.py")
        result = review(root, changed("../ingest/load.py"), graph=graph)
        assert [n["id"] for n in result["changedNodes"]] == [LOADER]
        [row] = result["upstream"]
        assert row["id"] == LOADER and row["pipeline"]["loads"] == ["raw_orders"]
        assert row["confidence"] == "declared" and row["reason"] is None  # not capped
        assert [(v["source"], v["target"]) for v in row["via"]] == [(RAW_ORDERS, LOADER)]
        assert RAW_ORDERS in by_id(result["impacted"]) and LOADER not in by_id(result["impacted"])
        assert " · 1 upstream · " in result["markdown"]

    def test_a_changed_loader_of_the_sources_table_is_listed(self, root):
        graph = graph_of(root)
        table = graph.nodes[RAW_ORDERS].relation_id
        loader(graph, target=table, confidence=Confidence.HEURISTIC, file_path="ingest.py")
        [row] = review(root, changed("ingest.py"), graph=graph)["upstream"]
        assert row["pipeline"]["loads"] == ["raw_orders"] and row["confidence"] == "heuristic"

    def test_a_changed_loader_of_a_changed_source_is_one_row(self, root):
        graph = graph_of(root)
        loader(graph, file_path="ingest.py")
        [row] = review(root, changed(SOURCES_YML, "ingest.py"), graph=graph)["upstream"]
        assert row["id"] == LOADER and len(row["via"]) == 1

    def test_a_changed_task_that_loads_nothing_of_dbt_is_not_upstream(self, root):
        graph = graph_of(root)
        task = graph.add_node(
            Node("airflow:d.run", NodeKind.TASK, "run", tool="airflow", file_path="dags/d.py")
        )
        graph.add_edge(
            EdgeKind.ORCHESTRATES,
            task.id,
            f"{S}.orders",
            Evidence(Origin.DAG_STATIC, Confidence.INFERRED),
        )
        result = review(root, changed("dags/d.py"), graph=graph)
        assert result["upstream"] == [] and "### Upstream" not in result["markdown"]


class TestWhatATaskLoads:
    """A task row's ``loads``: what the change reaches through it (LP-b1i)."""

    def graph(self, root, kind):
        graph = graph_of(root)
        task = loader(graph, "dagster:nightly.publish", tool="dagster")
        graph.add_edge(
            kind, task.id, f"{S}.orders", Evidence(Origin.ANNOTATION, Confidence.DECLARED)
        )
        return graph

    def test_a_task_that_reads_a_changed_model_loads_what_it_writes(self, root):
        graph = self.graph(root, EdgeKind.CONSUMES)
        result = review(root, changed(ORDERS_SQL), graph=graph)
        row = by_id(result["impacted"])["dagster:nightly.publish"]
        assert row["pipeline"]["runs"] == ["orders"]
        assert row["pipeline"]["loads"] == ["raw_orders"]
        assert RAW_ORDERS in by_id(result["impacted"])

    def test_a_task_that_runs_a_changed_model_loads_nothing_the_change_reaches(self, root):
        """It writes nothing the model made (LP-5d3)."""
        graph = self.graph(root, EdgeKind.ORCHESTRATES)
        result = review(root, changed(ORDERS_SQL), graph=graph)
        row = by_id(result["impacted"])["dagster:nightly.publish"]
        assert row["pipeline"]["runs"] == ["orders"] and row["pipeline"]["loads"] == []
        assert RAW_ORDERS not in by_id(result["impacted"])

    def test_a_task_that_runs_after_one_is_after_it_and_runs_nothing(self, root):
        graph = graph_of(root)
        first = graph.add_node(Node("airflow:d.first", NodeKind.TASK, "first", tool="airflow"))
        then = graph.add_node(Node("airflow:d.then", NodeKind.TASK, "then", tool="airflow"))
        evidence = Evidence(Origin.DAG_STATIC, Confidence.DECLARED)
        graph.add_edge(EdgeKind.ORCHESTRATES, first.id, f"{S}.orders", evidence)
        graph.add_edge(EdgeKind.TASK_DEPENDS_ON, first.id, then.id, evidence)
        row = by_id(review(root, changed(ORDERS_SQL), graph=graph)["impacted"])[then.id]
        assert (row["pipeline"]["after"], row["pipeline"]["runs"], row["pipeline"]["loads"]) == (
            ["first"],
            [],
            [],
        )


class TestWhenARowRuns:
    """A row's cron, whatever its subkind (LP-1wo, the final phases' L2): its own, as a Dagster
    schedule's, or its pipeline's, as a GitHub Actions workflow's or a Databricks job's is. Built
    as tasks 10.5 and 10.8's readers will build them (D-n): the pipeline holds the schedule, and
    the rows are its jobs or tasks."""

    def pipeline(self, graph, tool, names, subkind, **properties):
        pipeline = pipeline_node_id(tool, *names)
        node = Node(pipeline, NodeKind.PIPELINE, names[-1], tool=tool, subkind=subkind)
        node.properties.update(pipeline=pipeline_property(pipeline), **properties)
        return graph.add_node(node)

    def task(self, graph, pipeline, name, subkind, **properties):
        node = Node(
            task_node_id(pipeline.id, name),
            NodeKind.TASK,
            name,
            tool=pipeline.tool,
            subkind=subkind,
        )
        node.properties.update(pipeline=pipeline.properties["pipeline"], **properties)
        return graph.add_node(node)

    def test_a_workflow_s_jobs_show_its_crons(self, root):
        """A workflow may have several, which are one name, joined (10.8's on.schedule)."""
        graph = graph_of(root)
        crons = ["0 6 * * *", "", 7, "30 1,13 * * 1-5"]  # what is not a cron is passed over
        workflow = self.pipeline(graph, "github_actions", ["dbt.yml"], "workflow", cron=crons)
        build = self.task(graph, workflow, "build", "job")
        then = self.task(graph, workflow, "notify", "job")
        evidence = Evidence(Origin.ANNOTATION, Confidence.DECLARED)
        graph.add_edge(EdgeKind.ORCHESTRATES, build.id, f"{S}.orders", evidence)
        graph.add_edge(EdgeKind.TASK_DEPENDS_ON, build.id, then.id, evidence)
        result = review(root, changed(ORDERS_SQL), graph=graph)
        rows = by_id(result["impacted"])
        for task in (build, then):
            detail = rows[task.id]["pipeline"]
            assert (detail["pipeline"], detail["cron"]) == ("dbt.yml", "0 6 * * *; 30 1,13 * * 1-5")
            assert "job" not in detail
        assert workflow.id not in rows  # the workflow itself runs nothing
        assert "cron `0 6 * * *; 30 1,13 * * 1-5`" in result["markdown"]

    def test_a_task_s_own_cron_is_shown_before_its_job_s(self, root):
        graph = graph_of(root)
        job = self.pipeline(
            graph, "databricks", ["shop", "job", "nightly"], "job", cron="0 0 3 * * ?"
        )
        run = self.task(graph, job, "run_dbt", "dbt_task")
        own = self.task(graph, job, "refresh", "dbt_task", cron="0 0 4 * * ?")
        evidence = Evidence(Origin.ANNOTATION, Confidence.DECLARED)
        for task in (run, own):
            graph.add_edge(EdgeKind.ORCHESTRATES, task.id, f"{S}.orders", evidence)
        rows = by_id(review(root, changed(ORDERS_SQL), graph=graph)["impacted"])
        assert rows[run.id]["pipeline"]["cron"] == "0 0 3 * * ?"
        assert rows[own.id]["pipeline"]["cron"] == "0 0 4 * * ?"

    def test_a_row_with_no_cron_has_none(self, root):
        """A DAG's schedule is not read; and a task takes its pipeline's cron, not another
        task's that its pipeline property happens to name."""
        graph = graph_of(root)
        graph.add_node(Node("airflow:d", NodeKind.PIPELINE, "d", tool="airflow", subkind="dag"))
        first = graph.add_node(Node("airflow:d.first", NodeKind.TASK, "first", tool="airflow"))
        first.properties["dag"] = "d"
        other = graph.add_node(Node("x:t", NodeKind.TASK, "t", tool="x"))
        other.properties["cron"] = "@daily"
        odd = graph.add_node(Node("x:t.u", NodeKind.TASK, "u", tool="x"))
        odd.properties["pipeline"] = "t"
        evidence = Evidence(Origin.ANNOTATION, Confidence.DECLARED)
        for task in (first, odd):
            graph.add_edge(EdgeKind.ORCHESTRATES, task.id, f"{S}.orders", evidence)
        rows = by_id(review(root, changed(ORDERS_SQL), graph=graph)["impacted"])
        assert "cron" not in rows[first.id]["pipeline"]
        assert "cron" not in rows[odd.id]["pipeline"]
