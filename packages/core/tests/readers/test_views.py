"""Protocol 2's views of pipelines, consumers and readers (task 7.5)."""

from __future__ import annotations

from lineagepilot_core.analysis.traversal import Direction, Granularity, steps
from lineagepilot_core.graph.ids import pipeline_node_id, pipeline_property, task_node_id
from lineagepilot_core.graph.model import (
    AIRFLOW,
    PIPELINE_KINDS,
    AirflowSummary,
    Column,
    Confidence,
    EdgeKind,
    Evidence,
    Location,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    Unresolved,
)
from lineagepilot_core.readers.registry import READERS
from lineagepilot_core.readers.views import consumers_view, pipelines_view, reader_summaries

ORDERS = "model.shop.orders"
ITEMS = "model.shop.items"
RAW = "source.shop.raw.orders"
DAG = "airflow:daily"
RUN = "airflow:daily.run_orders"
LOAD = "dagster:ingest.load_orders"
VIEW = "looker:view.orders"
METRIC = "metric.shop.revenue"
SCANNED = Evidence(Origin.DAG_STATIC, Confidence.INFERRED, location=Location("dags/d.py"))
DECLARED = Evidence(Origin.ANNOTATION, Confidence.DECLARED)
GUESSED = Evidence(Origin.ANNOTATION, Confidence.HEURISTIC)


def graph() -> MetadataGraph:
    g = MetadataGraph()
    for node_id, kind in (
        (ORDERS, NodeKind.MODEL),
        (ITEMS, NodeKind.MODEL),
        (RAW, NodeKind.SOURCE),
    ):
        g.add_node(Node(node_id, kind, node_id.rsplit(".", 1)[1]))
    g.add_node(Node(DAG, NodeKind.PIPELINE, "daily", tool="airflow", subkind="dag", owner="etl"))
    g.add_node(
        Node(
            RUN,
            NodeKind.TASK,
            "run_orders",
            tool="airflow",
            subkind="task",
            properties={"dag": "daily", "operator": "BashOperator", "notes": ["n"]},
        )
    )
    g.add_node(
        Node(
            LOAD,
            NodeKind.TASK,
            "load_orders",
            tool="dagster",
            subkind="asset",
            properties={"pipeline": "ingest"},
        )
    )
    g.add_node(Node(VIEW, NodeKind.CONSUMER, "orders", tool="looker", subkind="view"))
    g.add_node(Node(METRIC, NodeKind.CONSUMER, "revenue", tool="dbt_semantic", subkind="metric"))
    g.add_column(Column(f"{ORDERS}#amount", ORDERS, "amount"))
    g.add_column(Column(f"{ORDERS}#id", ORDERS, "id"))
    g.add_column(Column(f"{VIEW}#total", VIEW, "total"))
    g.add_column(Column(f"{VIEW}#order_id", VIEW, "order_id"))
    g.add_edge(EdgeKind.ORCHESTRATES, RUN, ORDERS, SCANNED, transformation="dbt run")
    g.add_edge(EdgeKind.TASK_DEPENDS_ON, DAG, RUN, SCANNED)
    g.add_edge(EdgeKind.LOADS, LOAD, RAW, DECLARED)
    g.add_edge(EdgeKind.CONSUMES, VIEW, ORDERS, DECLARED)
    g.add_edge(EdgeKind.CONSUMES, f"{VIEW}#total", f"{ORDERS}#amount", GUESSED)
    g.add_edge(EdgeKind.CONSUMES, f"{VIEW}#order_id", f"{ORDERS}#id", DECLARED)
    g.add_edge(EdgeKind.CONSUMES, METRIC, ORDERS, GUESSED)
    g.add_unresolved(Unresolved(RUN, "loop", "dags/d.py:3: a loop", SCANNED))
    g.add_unresolved(
        Unresolved(
            ORDERS, "column lineage", "no SQL", Evidence(Origin.MANIFEST, Confidence.HEURISTIC)
        )
    )
    return g


TABLE = "relation:db.raw.orders"  # the table RAW reads, which OTHER reads too
OTHER = "source.other.raw.orders"
LANDED = "relation:db.raw.landed"  # a table no source reads
BUILDER = "model.shop.orders_snapshot"  # a model that builds TABLE too
SYNC = "meltano:ingest.sync"
PEEK = "meltano:ingest.peek"  # a task that reads TABLE, and loads nothing
IN = {"pipeline": "ingest"}


def loaded_through_a_table() -> MetadataGraph:
    """A task that writes the table two sources read and a model builds, and a table no source
    reads; and a task that only reads the first table."""
    g = graph()
    g.add_node(Node(TABLE, NodeKind.RELATION, "orders"))
    g.add_node(Node(LANDED, NodeKind.RELATION, "landed"))
    g.add_node(Node(OTHER, NodeKind.SOURCE, "orders"))
    for source in (RAW, OTHER):  # as graph.build links each node to its table
        g.nodes[source].relation_id = TABLE
        g.add_edge(EdgeKind.MATERIALISES, source, TABLE, DECLARED)
    g.add_node(Node(BUILDER, NodeKind.MODEL, "orders_snapshot", relation_id=TABLE))
    g.add_edge(EdgeKind.MATERIALISES, BUILDER, TABLE, DECLARED)
    g.add_node(
        Node(SYNC, NodeKind.TASK, "sync", tool="meltano", subkind="task", properties=dict(IN))
    )
    for table in (TABLE, LANDED):
        g.add_edge(EdgeKind.LOADS, SYNC, table, SCANNED, transformation="writes")
    g.add_node(
        Node(PEEK, NodeKind.TASK, "peek", tool="meltano", subkind="task", properties=dict(IN))
    )
    g.add_edge(EdgeKind.CONSUMES, PEEK, TABLE, SCANNED, transformation="reads")
    return g


class TestPipelines:
    def test_every_pipeline_and_task(self):
        view = pipelines_view(graph())
        assert [p["id"] for p in view["pipelines"]] == [DAG, "dagster:ingest"]
        [run] = view["pipelines"][0]["tasks"]
        assert run["id"] == RUN and (run["kind"], run["tool"], run["subkind"]) == (
            "task",
            "airflow",
            "task",
        )
        assert run["nodes"] == [ORDERS] and run["how"] == ["dbt run"]
        assert run["confidence"] == "inferred" and run["origins"] == ["dag_static"]
        assert view["pipelines"][0]["owner"] == "etl" and view["pipelines"][0]["subkind"] == "dag"
        # A task with no pipeline node of its own still has a pipeline, by its ID
        dagster = view["pipelines"][1]
        assert dagster["name"] == "ingest" and dagster["subkind"] is None
        assert dagster["tasks"][0]["nodes"] == [RAW]  # what it loads

    def test_only_what_touches_some_nodes(self):
        view = pipelines_view(graph(), nodes=[RAW])
        assert [t["id"] for p in view["pipelines"] for t in p["tasks"]] == [LOAD]
        assert pipelines_view(graph(), nodes=[ITEMS])["pipelines"] == []

    def test_a_load_into_a_physical_table_is_listed_for_the_sources_that_read_it(self):
        """LP-4mz (U5): the task is about each source that reads the table, as traversal has it,
        not about the table itself, which the view is never asked for."""
        g = loaded_through_a_table()
        view = pipelines_view(g, nodes=[RAW])
        by_id = {t["id"]: t for p in view["pipelines"] for t in p["tasks"]}
        assert set(by_id) == {LOAD, SYNC}
        # Not PEEK, which only reads the table; only the node asked for, though the table is
        # another source's too
        assert by_id[SYNC]["nodes"] == [RAW] and by_id[SYNC]["how"] == ["writes"]
        assert by_id[SYNC]["confidence"] == "inferred"
        # What the view lists for a source is what traversal reaches upstream of it
        upstream = steps(g, RAW, Direction.UPSTREAM, Granularity.MODEL)
        assert set(by_id) == {s.ref for s in upstream if g.nodes[s.ref].kind in PIPELINE_KINDS}

    def test_every_task_lists_each_source_its_table_feeds_and_a_table_no_source_reads(self):
        view = pipelines_view(loaded_through_a_table())
        [sync] = [t for p in view["pipelines"] for t in p["tasks"] if t["id"] == SYNC]
        # The sources the table feeds, as traversal has it: not the model that builds it
        assert sync["nodes"] == sorted([LANDED, OTHER, RAW])
        [peek] = [t for p in view["pipelines"] for t in p["tasks"] if t["id"] == PEEK]
        assert peek["nodes"] == [TABLE]
        # The table both sources read is one edge: its evidence is counted once
        assert sync["origins"] == ["dag_static"] and sync["how"] == ["writes"]

    def test_only_some_tools(self):
        view = pipelines_view(graph(), tools=["airflow"])
        assert [p["id"] for p in view["pipelines"]] == [DAG]
        assert [u["subject"] for u in view["unknowns"]] == [RUN]
        assert pipelines_view(graph(), tools=["meltano"]) == {"pipelines": [], "unknowns": []}

    def test_a_task_is_in_the_pipeline_its_property_names_whatever_dots_its_id_has(self):
        """LP-96p (D-s): a workflow's file name has dots, so its job's ID cannot be split."""
        g = graph()
        workflow = pipeline_node_id("github_actions", "dbt.ci.yml")
        build = task_node_id(workflow, "build")
        g.add_node(Node(workflow, NodeKind.PIPELINE, "dbt.ci.yml", tool="github_actions"))
        g.add_node(
            Node(
                build,
                NodeKind.TASK,
                "build",
                tool="github_actions",
                subkind="job",
                properties={"pipeline": pipeline_property(workflow)},
            )
        )
        g.add_edge(EdgeKind.ORCHESTRATES, build, ORDERS, SCANNED)
        # A task that says nothing of its pipeline is not put in one by a guess at its ID
        g.add_node(Node("meltano:a.b.c", NodeKind.TASK, "c", tool="meltano", subkind="task"))
        g.add_edge(EdgeKind.LOADS, "meltano:a.b.c", RAW, SCANNED)
        view = pipelines_view(g, tools=["github_actions", "meltano"])
        tasks = {p["id"]: [t["id"] for t in p["tasks"]] for p in view["pipelines"]}
        assert tasks == {workflow: [build], "meltano:a.b.c": ["meltano:a.b.c"]}
        assert workflow == "github_actions:dbt.ci.yml" and build == f"{workflow}.build"


class TestConsumers:
    def test_what_reads_a_node_and_which_columns(self):
        view = consumers_view(graph(), [ORDERS])
        assert [c["id"] for c in view["consumers"]] == [VIEW, METRIC]  # by ID
        looker, metric = view["consumers"]
        assert metric["reads"] == [
            {"node": ORDERS, "columns": [], "confidence": "heuristic", "origins": ["annotation"]}
        ]
        assert (looker["tool"], looker["subkind"]) == ("looker", "view")
        # The view reads the whole model, and two of its columns: the strongest evidence counts
        assert looker["reads"] == [
            {
                "node": ORDERS,
                "columns": ["amount", "id"],
                "confidence": "declared",
                "origins": ["annotation"],
            }
        ]

    def test_a_node_nothing_reads(self):
        assert consumers_view(graph(), [ITEMS, ITEMS]) == {"consumers": []}

    def test_a_consumer_is_read_by_what_reads_it_not_by_its_own_fields(self):
        """The Consumers view asks this of a LookML or TMDL file's own nodes (U3)."""
        g = graph()
        explore = "looker:explore.shop.orders"
        g.add_node(Node(explore, NodeKind.CONSUMER, "orders", tool="looker", subkind="explore"))
        g.add_column(Column(f"{VIEW}#revenue", VIEW, "revenue"))
        g.add_edge(EdgeKind.CONSUMES, f"{VIEW}#revenue", f"{VIEW}#total", DECLARED)
        assert consumers_view(g, [VIEW]) == {"consumers": []}
        g.add_edge(EdgeKind.CONSUMES, explore, VIEW, DECLARED)
        assert [c["id"] for c in consumers_view(g, [VIEW])["consumers"]] == [explore]


class TestReaderSummaries:
    def test_each_reader_of_pipelines_says_what_it_read(self):
        g = graph()
        assert reader_summaries(g, PIPELINE_KINDS) == [], "no reader read into it (LP-kex)"
        READERS[AIRFLOW].mark_not_analysed(g, "the DAG files are still being read")
        [airflow] = reader_summaries(g, PIPELINE_KINDS)
        assert airflow["tool"] == "airflow" and not airflow["analysed"]
        assert airflow["reason"] == "the DAG files are still being read"
        g.airflow = AirflowSummary(
            analysed=True, dag_files=3, dags=2, tasks=5, folders=("**/dags",)
        )
        [airflow] = reader_summaries(g, PIPELINE_KINDS)
        assert (airflow["files"], airflow["pipelines"], airflow["tasks"]) == (3, 2, 5)
        assert airflow["paths"] == ["**/dags"] and airflow["consumers"] == 0

    def test_no_reader_reads_consumers_yet(self):
        assert reader_summaries(graph(), {NodeKind.CONSUMER}) == []
