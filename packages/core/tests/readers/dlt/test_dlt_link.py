"""What a read of the dlt pipelines adds to the impact shop's graph (task 11.4): ``loads`` to the
dbt sources its resources fill, as D-aa to D-ac say, ``orchestrates`` from dlt's dbt runner, and
an unknown for what cannot be read."""

from __future__ import annotations

import pytest
from dlt_support import (
    PIPELINE,
    RAW_CUSTOMERS,
    RAW_ORDERS,
    RESOURCES,
    SCRIPT,
    SHOP,
    S,
    add_sources,
    linked,
    make_shop,
    ours,
    out,
    unknowns,
)

from lineagepilot_core.graph.model import DLT, Confidence, EdgeKind, NodeKind

ORDERS_TASK = f"{PIPELINE}.raw_orders"
CUSTOMERS_TASK = f"{PIPELINE}.raw_customers"


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


def loads(graph, task: str) -> dict[str, Confidence]:
    return {
        downstream: edge.confidence
        for (kind, downstream), edge in out(graph, task).items()
        if kind is EdgeKind.LOADS
    }


def script(pipeline: str, run: str = "shop()", head: str = RESOURCES, after: str = "") -> str:
    return (
        head
        + f"""

@dlt.source
def shop():
    return orders, raw_customers


pipeline = dlt.pipeline({pipeline})
pipeline.run({run})
{after}"""
    )


DUCKDB = 'pipeline_name="shop", destination="duckdb"'


class TestTheShop:
    """The linking fixture: a pipeline that loads the shop's raw tables into ``main_raw``, which
    its dbt sources read."""

    def test_its_resources_load_the_sources(self, shop):
        graph, _ = linked(shop, SHOP)
        assert loads(graph, ORDERS_TASK) == {RAW_ORDERS: Confidence.INFERRED}
        assert loads(graph, CUSTOMERS_TASK) == {RAW_CUSTOMERS: Confidence.INFERRED}
        edge = out(graph, ORDERS_TASK)[EdgeKind.LOADS, RAW_ORDERS]
        assert edge.transformation == "loads, with dlt"
        assert edge.evidence[0].location.path == SCRIPT

    def test_its_nodes(self, shop):
        graph, _ = linked(shop, SHOP)
        nodes = ours(graph)
        assert set(nodes) == {PIPELINE, ORDERS_TASK, CUSTOMERS_TASK}
        pipeline = nodes[PIPELINE]
        assert (pipeline.kind, pipeline.subkind, pipeline.name) == (
            NodeKind.PIPELINE,
            "pipeline",
            "shop",
        )
        task = nodes[ORDERS_TASK]
        assert (task.kind, task.subkind, task.properties["pipeline"]) == (
            NodeKind.TASK,
            "resource",
            "shop",
        )
        summary = graph.readers[DLT]
        assert (summary.analysed, summary.pipelines, summary.tasks, summary.links) == (
            True,
            1,
            2,
            2,
        )
        assert (summary.unknowns, summary.unlinked, summary.files) == (0, 0, 1)

    def test_a_dataset_from_the_configuration_is_heuristic(self, shop):
        files = {
            SCRIPT: script(DUCKDB),
            "load/.dlt/config.toml": '[pipelines.shop]\ndataset_name = "main_raw"\n',
        }
        graph, _ = linked(shop, files)
        assert loads(graph, ORDERS_TASK) == {RAW_ORDERS: Confidence.HEURISTIC}
        assert ours(graph)[PIPELINE].config_paths == ["load/.dlt/config.toml"]

    def test_a_dataset_that_is_not_known_matches_by_the_table_alone(self, shop):
        graph, _ = linked(shop, "import os\n" + script(f"{DUCKDB}, dataset_name=os.environ['D']"))
        assert loads(graph, ORDERS_TASK) == {RAW_ORDERS: Confidence.HEURISTIC}
        assert any("dataset_name=" in why for _, why in unknowns(graph))

    def test_another_dataset_loads_nothing(self, shop):
        graph, _ = linked(shop, script(f'{DUCKDB}, dataset_name="elsewhere"'))
        assert ours(graph) == {} and graph.readers[DLT].unlinked == 1

    def test_a_run_nothing_calls_is_heuristic(self, shop):
        code = (
            RESOURCES
            + """

def load():
    pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
    pipeline.run([orders, raw_customers])
"""
        )
        graph, _ = linked(shop, code)
        assert loads(graph, ORDERS_TASK) == {RAW_ORDERS: Confidence.HEURISTIC}


class TestChildTables:
    """D-ac: a source on ``<table>__<child>`` reads a child table dlt makes from nested data."""

    def test_a_child_table_is_heuristic(self, shop):
        [items] = add_sources(shop, "raw_orders__items")
        graph, _ = linked(shop, SHOP)
        assert loads(graph, ORDERS_TASK) == {
            RAW_ORDERS: Confidence.INFERRED,
            items: Confidence.HEURISTIC,
        }
        edge = out(graph, ORDERS_TASK)[EdgeKind.LOADS, items]
        assert edge.transformation == "loads a child table of its resource's, with dlt"

    def test_within_max_table_nesting(self, shop):
        items, deeper = add_sources(shop, "raw_orders__items", "raw_orders__items__taxes")
        code = SHOP.replace(
            '@dlt.resource(name="raw_orders")',
            '@dlt.resource(name="raw_orders", max_table_nesting=1)',
        )
        graph, _ = linked(shop, code)
        assert set(loads(graph, ORDERS_TASK)) == {RAW_ORDERS, items}

    def test_a_source_s_max_table_nesting(self, shop):
        add_sources(shop, "raw_orders__items")
        code = SHOP.replace("@dlt.source\n", "@dlt.source(max_table_nesting=0)\n")
        graph, _ = linked(shop, code)
        assert set(loads(graph, ORDERS_TASK)) == {RAW_ORDERS}


class TestDltTables:
    def test_a_source_on_dlt_loads_is_the_dlt_task_s(self, shop):
        [own] = add_sources(shop, "_dlt_loads")
        graph, _ = linked(shop, SHOP)
        task = ours(graph)[f"{PIPELINE}._dlt"]
        assert task.subkind == "dlt_tables"
        assert loads(graph, task.id) == {own: Confidence.INFERRED}

    def test_without_one_there_is_no_dlt_task(self, shop):
        graph, _ = linked(shop, SHOP)
        assert f"{PIPELINE}._dlt" not in ours(graph)


class TestModels:
    def test_a_table_that_is_a_model_s_is_an_unknown(self, shop):
        """D-u and D-z: no edge, and an unknown that names the model."""
        code = RESOURCES.replace('name="raw_orders"', 'name="orders"')
        graph, _ = linked(shop, script(f'{DUCKDB}, dataset_name="main"', "orders", head=code))
        task = f"{PIPELINE}.orders"
        assert loads(graph, task) == {}
        [(subject, why)] = unknowns(graph)
        assert subject == task and f"{S}.orders" in why

    def test_several_relations_end_with_the_name(self, shop):
        add_sources(shop, "orders", schema="other")
        code = RESOURCES.replace('name="raw_orders"', 'name="orders"')
        graph, _ = linked(
            shop,
            "import os\n" + script(f"{DUCKDB}, dataset_name=os.environ['D']", "orders", head=code),
        )
        assert loads(graph, f"{PIPELINE}.orders") == {}
        assert any("is the end of 2 relations' names" in why for _, why in unknowns(graph))


class TestSqlDatabase:
    """D-ab: ``sql_database`` with no ``table_names`` loads every dbt source in its dataset that
    nothing else loads by name, ``heuristic``."""

    CODE = """
import dlt
from dlt.sources.sql_database import sql_database

pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run(sql_database({args}))
"""

    def test_with_table_names(self, shop):
        graph, _ = linked(shop, self.CODE.format(args='table_names=["raw_orders"]'))
        assert loads(graph, ORDERS_TASK) == {RAW_ORDERS: Confidence.INFERRED}

    def test_without_them(self, shop):
        graph, _ = linked(shop, self.CODE.format(args=""))
        task = f"{PIPELINE}.sql_database"
        assert loads(graph, task) == {
            RAW_ORDERS: Confidence.HEURISTIC,
            RAW_CUSTOMERS: Confidence.HEURISTIC,
        }
        edge = out(graph, task)[EdgeKind.LOADS, RAW_ORDERS]
        assert edge.transformation == "loads a table the database has, with dlt"

    def test_a_table_another_resource_loads_by_name_is_its_own(self, shop):
        code = (
            RESOURCES
            + """
from dlt.sources.sql_database import sql_database

pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run([orders, sql_database()])
"""
        )
        graph, _ = linked(shop, code)
        assert loads(graph, ORDERS_TASK) == {RAW_ORDERS: Confidence.INFERRED}
        assert loads(graph, f"{PIPELINE}.sql_database") == {RAW_CUSTOMERS: Confidence.HEURISTIC}

    def test_with_no_known_dataset_it_is_an_unknown(self, shop):
        code = "import os\n" + self.CODE.format(args="").replace(
            'dataset_name="main_raw"', "dataset_name=os.environ['D']"
        )
        graph, _ = linked(shop, code)
        assert loads(graph, f"{PIPELINE}.sql_database") == {}


class TestRestApi:
    def test_its_resources_load_the_sources(self, shop):
        code = """
import dlt
from dlt.sources.rest_api import rest_api_source

source = rest_api_source({
    "client": {"base_url": "https://api.example.com/"},
    "resources": ["raw_orders", {"name": "customers", "table_name": "raw_customers"}],
})
dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw").run(source)
"""
        graph, _ = linked(shop, code)
        assert loads(graph, ORDERS_TASK) == {RAW_ORDERS: Confidence.INFERRED}
        assert loads(graph, f"{PIPELINE}.customers") == {RAW_CUSTOMERS: Confidence.INFERRED}


class TestRunner:
    """dlt's dbt runner ``orchestrates`` what its commands run, as a DAG's dbt command does."""

    def test_in_the_workspace_s_project(self, shop):
        graph, _ = linked(shop, SHOP + 'dlt.dbt.package(pipeline, "..").run_all()\n')
        task = ours(graph)[f"{PIPELINE}.dbt:impact_shop"]
        assert task.subkind == "dbt_package"
        orchestrated = {d for (k, d) in out(graph, task.id) if k is EdgeKind.ORCHESTRATES}
        assert {f"{S}.orders", f"{S}.stg_orders", "seed.impact_shop.raw_orders"} <= orchestrated

    def test_a_runner_alone_puts_the_pipeline_in_the_graph(self, shop):
        code = script(
            f'{DUCKDB}, dataset_name="elsewhere"', after='dlt.dbt.package(pipeline, "..").run()\n'
        )
        graph, _ = linked(shop, code)
        assert f"{PIPELINE}.dbt:impact_shop" in ours(graph)
        assert loads(graph, ORDERS_TASK) == {}

    def test_from_a_git_url(self, shop):
        url = "https://github.com/example/shop_dbt.git"
        graph, _ = linked(shop, SHOP + f'dlt.dbt.package(pipeline, "{url}").run_all()\n')
        task = f"{PIPELINE}.dbt:shop_dbt"
        assert task in ours(graph)
        [(subject, why)] = unknowns(graph)
        assert subject == task and url in why
        [unknown] = [u for u in graph.unresolved if u.subject == task]
        assert unknown.reference == "remote manifest"


class TestUnknowns:
    def test_dev_mode(self, shop):
        """The pipeline is an unknown, and it loads nothing: each run's dataset is its own."""
        graph, _ = linked(shop, script(f'{DUCKDB}, dataset_name="main_raw", dev_mode=True'))
        assert loads(graph, ORDERS_TASK) == {}
        [(subject, why)] = unknowns(graph)
        assert subject == PIPELINE
        assert (
            f"{SCRIPT}:20: the pipeline runs with dev_mode, which gives each run a dataset" in why
        )

    def test_a_table_from_a_function(self, shop):
        code = RESOURCES.replace(
            'name="raw_orders"', 'name="raw_orders", table_name=lambda r: r["t"]'
        )
        graph, _ = linked(shop, script(f'{DUCKDB}, dataset_name="main_raw"', head=code))
        assert loads(graph, ORDERS_TASK) == {}
        assert any(
            subject == ORDERS_TASK and "its table_name is a function" in why
            for subject, why in unknowns(graph)
        )

    def test_data_not_read_in_a_pipeline_in_the_graph_is_counted(self, shop):
        """What a run gives that is not read is counted as opaque, though its pipeline is in the
        graph, as a Databricks job's task is."""
        code = script(f'{DUCKDB}, dataset_name="main_raw"', run="[orders, rows()]")
        graph, _ = linked(shop, code)
        assert loads(graph, ORDERS_TASK) == {RAW_ORDERS: Confidence.INFERRED}
        assert graph.readers[DLT].opaque_tasks == 1
        assert any(subject == PIPELINE for subject, _ in unknowns(graph))


class TestUnlinked:
    def test_filesystem(self, shop):
        graph, _ = linked(
            shop, script('pipeline_name="shop", destination="filesystem", dataset_name="main_raw"')
        )
        assert ours(graph) == {}
        summary = graph.readers[DLT]
        assert (summary.unlinked, summary.pipelines, summary.links) == (1, 0, 0)

    def test_a_vector_store(self, shop):
        graph, _ = linked(
            shop, script('pipeline_name="shop", destination="qdrant", dataset_name="main_raw"')
        )
        assert ours(graph) == {} and graph.readers[DLT].unlinked == 1


class TestWhichDlt:
    """D-v: a file is dlthub's if it uses dlthub's names on ``dlt`` and none of Databricks'."""

    def test_both_is_an_unknown(self, shop):
        code = SHOP + "\n@dlt.table\ndef bronze():\n    return spark.table('x')\n"
        graph, scan = linked(shop, code)
        assert scan["pipelines"] == []
        [(subject, why)] = unknowns(graph)
        assert subject == f"dlt:{SCRIPT}"
        assert why.startswith(
            f"{SCRIPT}:4: the file uses dlthub's dlt.resource (line 4) and Databricks' dlt.table "
            "(line 22), so which dlt it imports is not known"
        )

    def test_neither_is_silent(self, shop):
        graph, scan = linked(shop, "import dlt\n\nprint(dlt)\n")
        assert scan["pipelines"] == [] and scan["unknowns"] == [] and unknowns(graph) == []
        assert graph.readers[DLT].reason == "no dlt pipelines found in the files that import dlt"

    def test_databricks_names_alone_are_not_read(self, shop):
        graph, scan = linked(shop, "import dlt\n\n@dlt.table\ndef bronze():\n    return 1\n")
        assert scan["pipelines"] == [] and unknowns(graph) == []


class TestAnnotations:
    def test_a_declared_task_is_linked(self, shop):
        lineage = (
            "pipelines:\n  - pipeline_id: declared\n    tool: dlt\n"
            f"    tasks:\n      - {{task_id: t, produces: [{RAW_ORDERS}]}}\n"
        )
        graph, _ = linked(shop, SHOP, annotations=lineage)
        assert {"dlt:declared", "dlt:declared.t"} <= set(ours(graph))
        assert loads(graph, "dlt:declared.t") == {RAW_ORDERS: Confidence.DECLARED}
        assert loads(graph, ORDERS_TASK) == {RAW_ORDERS: Confidence.INFERRED}
