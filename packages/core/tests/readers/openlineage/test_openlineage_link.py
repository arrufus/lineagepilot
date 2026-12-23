"""What a read of the OpenLineage files adds to the impact shop's graph (task 11.6): a pipeline for
each root job and a task for each job with inputs or outputs, ``loads`` to the dbt sources its
outputs fill and ``consumes`` from the dbt nodes its inputs read, and an unknown for what cannot be
linked."""

from __future__ import annotations

import pytest
from openlineage_support import (
    ORDERS,
    POSTGRES,
    RAW_CUSTOMERS,
    RAW_ORDERS,
    S,
    dataset,
    job_type,
    lines,
    linked,
    make_shop,
    ours,
    out,
    parent,
    read,
    run_event,
    table,
    unknowns,
)

from lineagepilot_core.analysis.review import BaseRef, ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import (
    OPENLINEAGE,
    Confidence,
    EdgeKind,
    Node,
    NodeKind,
    Origin,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.openlineage.link import link_openlineage
from lineagepilot_core.readers.openlineage.reader import OpenLineageReader

READER = OpenLineageReader()
FILE = "openlineage/events.jsonl"
RAW = "impact_shop.main_raw"
SPARK = "openlineage:spark/customer_load"
EXPORT = "openlineage:finance/export_orders"


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


def edges(graph, task):
    return {(k.value, target): e.confidence.value for (k, target), e in out(graph, task).items()}


class TestTheShop:
    """impact-shop's OpenLineage files: an Airflow DAG's run, a Spark job that writes a file a
    Hive table is, and an export's job event. Here the Airflow reader is not linked, so Airflow's
    job is a task of its own (D-ai)."""

    @pytest.fixture
    def graph(self, tmp_path):
        return linked(make_shop(tmp_path / "shop", openlineage=True))[0]

    def test_its_pipelines_and_tasks(self, graph):
        found = {n.id: (n.kind.value, n.subkind, n.name) for n in ours(graph).values()}
        assert found == {
            "openlineage:default/ingest": ("pipeline", "dag", "ingest"),
            "openlineage:default/ingest.load_orders": ("task", "job", "load_orders"),
            SPARK: ("pipeline", "application", "customer_load"),
            f"{SPARK}.execute_insert_into_hadoop_fs_relation_command": (
                "task",
                "job",
                "execute_insert_into_hadoop_fs_relation_command",
            ),
            EXPORT: ("pipeline", "job", "export_orders"),
            f"{EXPORT}.export_orders": ("task", "job", "export_orders"),
        }
        for node in ours(graph).values():
            assert node.properties["pipeline"] == node.id.removeprefix("openlineage:").split(".")[0]

    def test_what_each_task_reads_and_writes(self, graph):
        # Airflow's run events, by Postgres' naming: observed
        assert edges(graph, "openlineage:default/ingest.load_orders") == {
            ("loads", RAW_ORDERS): "observed"
        }
        # A file's path, by the Hive table its symlink names: in part, so heuristic
        spark = f"{SPARK}.execute_insert_into_hadoop_fs_relation_command"
        assert edges(graph, spark) == {("loads", RAW_CUSTOMERS): "heuristic"}
        # A job event declares what its job reads
        assert edges(graph, f"{EXPORT}.export_orders") == {("consumes", ORDERS): "declared"}
        edge = out(graph, f"{EXPORT}.export_orders")[(EdgeKind.CONSUMES, ORDERS)]
        assert edge.transformation == "reads, as its OpenLineage events show"

    def test_each_task_s_files_and_notes(self, graph):
        task = graph.nodes["openlineage:default/ingest.load_orders"]
        assert (task.file_path, task.properties["line"]) == ("openlineage/ingest.jsonl", 1)
        # The review states each file's newest event's date: the first note, which its row shows
        assert task.properties["notes"] == [
            "its OpenLineage events are read from openlineage/ingest.jsonl, whose newest event "
            "is from 2026-12-20T06:01:12Z",
            "1 of its datasets matches no dbt relation, so it is not linked",
            "a job of Airflow's integration, whose task the Airflow reader does not have, so it "
            "is a task of its own",
        ]
        export = graph.nodes[f"{EXPORT}.export_orders"]
        assert export.properties["notes"][1] == (
            "1 of its datasets is a file's path, with no symlink to a table, so it names no "
            "table dbt reads"
        )

    def test_each_edge_s_evidence_names_its_file_and_its_newest_event(self, graph):
        edge = out(graph, "openlineage:default/ingest.load_orders")[(EdgeKind.LOADS, RAW_ORDERS)]
        (evidence,) = edge.evidence
        assert evidence.origin is Origin.OPENLINEAGE
        assert evidence.artifact.path == "openlineage/ingest.jsonl"
        assert evidence.artifact.generated_at == "2026-12-20T06:01:10Z"
        assert len(evidence.artifact.sha256) == 64
        # The task's COMPLETE event, the newest of the two that name it
        assert evidence.location.start_line == 2

    def test_its_summary(self, graph):
        summary = graph.readers[OPENLINEAGE]
        assert (summary.analysed, summary.reason, summary.files) == (True, None, 3)
        assert (summary.pipelines, summary.tasks, summary.links) == (3, 3, 3)
        assert (summary.unknowns, summary.opaque_tasks, summary.unlinked) == (0, 0, 0)
        assert summary.problems == ()

    def test_the_review_states_each_file_s_date(self, tmp_path):
        root = make_shop(tmp_path / "shop", openlineage=True)
        graph, _ = linked(root)
        files = [ChangedFile("models/marts/orders.sql", FileStatus.MODIFIED)]
        review = review_changes(graph, files, read_project(root), base=BaseRef("main", "0" * 40))
        markdown = review["markdown"]
        assert "#### OpenLineage (1 task in 1 pipeline)" in markdown
        row = next(line for line in markdown.splitlines() if "`export_orders`" in line)
        assert "OpenLineage events `exports/orders.openlineage.json`" in row
        assert "whose newest event is from 2026-12-18T09:00:00Z" in row


class TestIds:
    def test_a_task_is_in_its_root_s_pipeline(self, shop):
        """The mapping note's examples: a job whose parent is orders_etl, and a job alone."""
        files = {
            FILE: lines(
                run_event(
                    "orders_etl.count_orders",
                    [],
                    [table(f"{RAW}.raw_orders")],
                    run_facets={"parent": parent("default", "orders_etl")},
                ),
                run_event("load_orders", [], [table(f"{RAW}.raw_customers")]),
            )
        }
        graph, _ = linked(shop, files)
        assert "openlineage:default/orders_etl.count_orders" in graph.nodes
        assert "openlineage:default/load_orders.load_orders" in graph.nodes
        root = graph.nodes["openlineage:default/orders_etl"]
        assert (root.kind, root.subkind, root.properties["pipeline"]) == (
            NodeKind.PIPELINE,
            "job",
            "default/orders_etl",
        )

    def test_a_job_in_another_namespace_than_its_root_s(self, shop):
        job = run_event(
            "count",
            [],
            [table(f"{RAW}.raw_orders")],
            namespace="spark",
            run_facets={"parent": parent("default", "orders_etl.task", ("default", "orders_etl"))},
        )
        graph, _ = linked(shop, {FILE: lines(job)})
        task = graph.nodes["openlineage:default/orders_etl.spark/count"]
        assert task.name == "spark/count" and task.properties["pipeline"] == "default/orders_etl"

    def test_a_name_is_escaped_in_its_id(self, shop):
        """D-s: ``%``, ``#`` and ``/`` are percent-encoded."""
        job = run_event("a/b#c%d", [], [table(f"{RAW}.raw_orders")], namespace="s3://x/y")
        graph, _ = linked(shop, {FILE: lines(job)})
        assert "openlineage:s3:%2F%2Fx%2Fy/a%2Fb%23c%25d.a%2Fb%23c%25d" in graph.nodes

    def test_a_root_s_subkind_is_its_job_type(self, shop):
        dag = run_event("nightly", job_facets={"jobType": job_type("AIRFLOW", "DAG")})
        odd = run_event("odd", job_facets={"jobType": job_type("X", "Not A Word!")})
        task = run_event(
            "nightly.load",
            [],
            [table(f"{RAW}.raw_orders")],
            run_facets={"parent": parent("default", "nightly")},
        )
        alone = run_event(
            "odd.load",
            [],
            [table(f"{RAW}.raw_orders")],
            run_facets={"parent": parent("default", "odd")},
        )
        graph, _ = linked(shop, {FILE: lines(dag, odd, task, alone)})
        assert graph.nodes["openlineage:default/nightly"].subkind == "dag"
        assert graph.nodes["openlineage:default/odd"].subkind == "job"

    def test_two_jobs_with_one_id_are_one_task(self, shop):
        """``orders_etl.b`` in its root, and ``b`` whose root is orders_etl: both ``….b``."""
        under = run_event(
            "orders_etl.b",
            [],
            [table(f"{RAW}.raw_orders")],
            run_facets={"parent": parent("default", "orders_etl")},
        )
        named = run_event(
            "b",
            [],
            [table(f"{RAW}.raw_customers")],
            run_facets={"parent": parent("default", "orders_etl")},
        )
        graph, _ = linked(shop, {FILE: lines(under, named)})
        assert edges(graph, "openlineage:default/orders_etl.b") == {
            ("loads", RAW_ORDERS): "observed",
            ("loads", RAW_CUSTOMERS): "observed",
        }


class TestMatching:
    def test_an_output_into_a_model_s_relation_is_an_unknown(self, shop):
        """D-u: two tools write the table, so which one its readers get is not known."""
        job = run_event("export", [], [table("impact_shop.main.orders")])
        graph, _ = linked(shop, {FILE: lines(job)})
        task = "openlineage:default/export.export"
        assert edges(graph, task) == {}
        ((subject, label, reason),) = unknowns(graph)
        assert (subject, label) == (task, "table dbt builds")
        assert reason.startswith(
            f"{FILE}:1: its output, impact_shop.main.orders, is the table dbt builds for "
            f"{S}.orders, so the job writes over it."
        )
        assert graph.readers[OPENLINEAGE].unknowns == 1

    def test_a_name_matched_in_part_is_heuristic(self, shop):
        job = run_event("load", [CUSTOMERS_PARTIAL], [table("main_raw.raw_orders")])
        graph, _ = linked(shop, {FILE: lines(job)})
        # What it reads is what builds the table: the seed, which the source reads
        assert edges(graph, "openlineage:default/load.load") == {
            ("loads", RAW_ORDERS): "heuristic",
            ("consumes", "seed.impact_shop.raw_customers"): "heuristic",
        }

    def test_a_name_several_relations_end_with_is_an_unknown(self, shop, tmp_path):
        """D-m."""
        scan = read(shop, {FILE: lines(run_event("load", [], [table("main.orders")]))})
        graph = index_project(shop).graph
        graph.add_node(Node("relation:other_db.main.orders", NodeKind.RELATION, "orders"))
        link_openlineage(graph, scan)
        ((_, label, reason),) = unknowns(graph)
        assert label == "value not known"
        assert "the table name 'main.orders' is the end of 2 relations' names" in reason
        assert edges(graph, "openlineage:default/load.load") == {}

    def test_a_file_s_path_is_matched_by_its_symlinks(self, shop):
        """The dataset's own name first, then each TABLE identifier by its own namespace's rule."""
        path = dataset("s3://lake", "raw/orders", (POSTGRES, f"{RAW}.raw_orders"))
        own = dataset(POSTGRES, f"{RAW}.raw_customers", (POSTGRES, f"{RAW}.raw_orders"))
        graph, _ = linked(
            shop, {FILE: lines(run_event("a", [], [path]), run_event("b", [], [own]))}
        )
        assert edges(graph, "openlineage:default/a.a") == {("loads", RAW_ORDERS): "observed"}
        assert edges(graph, "openlineage:default/b.b") == {("loads", RAW_CUSTOMERS): "observed"}

    def test_symlinks_to_different_relations_are_an_unknown(self, shop):
        """D-m: which of them the file is cannot be known."""
        path = dataset(
            "s3://lake",
            "raw/orders",
            (POSTGRES, f"{RAW}.raw_orders"),
            ("hive://m", "main_raw.raw_customers"),
        )
        graph, _ = linked(shop, {FILE: lines(run_event("a", [], [path]))})
        assert edges(graph, "openlineage:default/a.a") == {}
        ((_, label, reason),) = unknowns(graph)
        assert label == "value not known"
        assert "has symlinks to 2 tables that are different dbt relations" in reason

    def test_what_is_not_matched_is_counted(self, shop):
        """The mapping note: another namespace is counted, not matched, and a name that matches
        nothing, as a production database's often does, is counted, not linked."""
        job = run_event(
            "load",
            [
                dataset("duckdb", "impact_shop.main.orders"),
                dataset("kafka://broker:9092", "orders"),
                dataset("gs://bucket", "orders.csv"),
                dataset("gs://bucket", "customers.csv"),
                table("prod.main.orders"),
                table("a.b.c.d"),
            ],
            [table(f"{RAW}.raw_orders")],
        )
        graph, _ = linked(shop, {FILE: lines(job)})
        notes = graph.nodes["openlineage:default/load.load"].properties["notes"]
        assert notes[1:] == [
            "2 of its datasets are files' paths, with no symlinks to tables, so they name no "
            "table dbt reads",
            "2 of its datasets are in a namespace that names no table dbt reads (duckdb, kafka), "
            "so they are not matched",
            "2 of its datasets match no dbt relation, so they are not linked",
        ]

    def test_a_pipeline_that_touches_no_dbt_node_is_counted(self, shop):
        job = run_event("load", [dataset("s3://b", "x")], [table("prod.main.orders")])
        bad = run_event("bad", [], [{"namespace": POSTGRES}], namespace="other")
        graph, _ = linked(shop, {FILE: lines(job, bad)}, valid=False)
        assert ours(graph) == {}
        summary = graph.readers[OPENLINEAGE]
        assert (summary.pipelines, summary.unlinked, summary.opaque_tasks) == (0, 2, 1)
        assert unknowns(graph) == []


CUSTOMERS_PARTIAL = table("raw_customers")


class TestTheAnnotationFile:
    def test_a_declared_task_is_linked_and_answers_its_unknowns(self, shop):
        job = run_event("export", [], [table("impact_shop.main.orders")])
        annotations = """
        pipelines:
          - pipeline_id: default/export
            tool: openlineage
            tasks:
              - {task_id: export, consumes: [model.impact_shop.orders]}
        """
        graph, _ = linked(shop, {FILE: lines(job)}, annotations=annotations)
        task = "openlineage:default/export.export"
        assert out(graph, task)[(EdgeKind.CONSUMES, ORDERS)].confidence is Confidence.DECLARED
        assert unknowns(graph) == []

    def test_what_it_acknowledges_is_answered(self, shop):
        job = run_event("export", [], [table("impact_shop.main.orders")])
        annotations = f"""
        acknowledged:
          - {{file: {FILE}, line: 1, reason: the export writes a copy}}
        """
        graph, _ = linked(shop, {FILE: lines(job)}, annotations=annotations)
        assert unknowns(graph) == []


class TestNothingFound:
    def test_in_the_workspace(self, shop):
        graph, _ = linked(shop)
        summary = graph.readers[OPENLINEAGE]
        assert (summary.analysed, summary.files) == (True, 0)
        assert summary.reason == "no OpenLineage files found in the workspace"

    def test_in_folders_that_are_set(self, shop):
        graph, _ = linked(shop, paths=["elsewhere"])
        summary = graph.readers[OPENLINEAGE]
        assert summary.analysed is False
        assert summary.reason == (
            "no OpenLineage files were found in elsewhere; set lineagePilot.openlineage.paths if "
            "they are elsewhere"
        )

    def test_files_with_no_job(self, shop):
        graph, _ = linked(shop, {FILE: lines(run_event("load"))})
        assert graph.readers[OPENLINEAGE].reason is None  # a job with nothing to link
        dbt = run_event("m", [], [], job_facets={"jobType": job_type("DBT", "MODEL")})
        graph, _ = linked(shop, {FILE: lines(dbt)})
        assert graph.readers[OPENLINEAGE].reason == (
            "the OpenLineage files hold jobs of dbt's integration only, which are not read"
        )


class TestUnlinking:
    def test_unlink_leaves_the_graph_as_it_was_indexed(self, tmp_path):
        root = make_shop(tmp_path / "shop", openlineage=True)
        graph, _ = linked(root)
        READER.unlink(graph)
        assert graph.stats() == index_project(root).graph.stats()
        assert OPENLINEAGE not in graph.readers and OPENLINEAGE not in graph.guests

    def test_linking_again_replaces_the_read(self, tmp_path):
        root = make_shop(tmp_path / "shop", openlineage=True)
        graph, scan = linked(root)
        before = graph.stats()
        READER.link(graph, scan)
        assert graph.stats() == before
        READER.link(graph, read(root, {"openlineage/ingest.jsonl": lines(run_event("x"))}))
        assert "openlineage:default/ingest.load_orders" not in graph.nodes
        assert f"{SPARK}.execute_insert_into_hadoop_fs_relation_command" in graph.nodes
