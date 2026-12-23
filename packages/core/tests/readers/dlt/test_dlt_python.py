"""What the dlt reader reads in a pipeline's Python (task 11.4): its name, its dataset, each
resource's table, and the sources that make resources, as the mapping note says (D-aa to D-ad).
Nothing in it is ever imported or run."""

from __future__ import annotations

import pytest
from dlt_support import (
    RESOURCES,
    SCRIPT,
    SHOP,
    make_shop,
    pipelines,
    read,
    reasons,
    resources,
    runs,
)


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


def pipeline(args: str, run: str = "shop()", head: str = RESOURCES) -> str:
    """A script with the shop's two resources in a source, a pipeline made with ``args`` and a
    run of ``run``."""
    return (
        head
        + f"""

@dlt.source
def shop():
    return orders, raw_customers


pipeline = dlt.pipeline({args})
pipeline.run({run})
"""
    )


DUCKDB = 'pipeline_name="shop", destination="duckdb"'


class TestPipelineName:
    def test_a_literal_name(self, shop):
        [found] = read(shop, SHOP)["pipelines"]
        assert (found["key"], found["named"], found["file"]) == ("shop", "argument", SCRIPT)
        assert found["notes"] == [] and found["unknowns"] == []

    def test_the_first_argument_is_the_name(self, shop):
        assert list(pipelines(read(shop, pipeline('"shop", destination="duckdb"')))) == ["shop"]

    def test_with_none_it_is_dlt_s_default_from_the_file(self, shop):
        """dlt names it ``dlt_`` and the stem of the script it runs, its ``sys.argv[0]``: here the
        file whose code makes it."""
        [found] = read(shop, pipeline('destination="duckdb"'))["pipelines"]
        assert (found["key"], found["named"]) == ("dlt_shop", "default")
        assert found["notes"] == [f"named by dlt's default, dlt_ and the stem of {SCRIPT}"]
        assert resources(read(shop), "dlt_shop")["raw_orders"]["dataset"] == "dlt_shop_dataset"

    def test_two_calls_with_one_name_are_one_pipeline(self, shop):
        code = (
            SHOP
            + """
again = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
again.run(raw_customers)
"""
        )
        scan = read(shop, code)
        assert list(pipelines(scan)) == ["shop"]
        assert [len(r["resources"]) for r in runs(scan)] == [2, 1]

    def test_a_name_that_is_not_known_is_the_file_s(self, shop):
        code = pipeline('pipeline_name=os.environ["NAME"], destination="duckdb"')
        [found] = read(shop, "import os\n" + code)["pipelines"]
        assert (found["key"], found["named"]) == (SCRIPT, "path")
        [(category, why)] = [(u["category"], u["reason"]) for u in found["unknowns"]]
        assert category == "not_literal"
        assert why.startswith("the pipeline's name is not known: its pipeline_name=")

    def test_a_name_from_a_variable_and_a_function(self, shop):
        code = (
            RESOURCES
            + """
NAME = "shop"


def make(name):
    return dlt.pipeline(pipeline_name=name, destination="duckdb", dataset_name="main_raw")


make(NAME).run([orders, raw_customers])
"""
        )
        assert set(resources(read(shop, code))) == {"raw_orders", "raw_customers"}


class TestDataset:
    def test_on_the_pipeline(self, shop):
        found = resources(read(shop, SHOP))["raw_orders"]
        assert (found["dataset"], found["confidence"], found["dataset_notes"]) == (
            "main_raw",
            "declared",
            [],
        )

    def test_on_run_it_wins(self, shop):
        code = pipeline(f'{DUCKDB}, dataset_name="other"', 'shop(), dataset_name="main_raw"')
        assert resources(read(shop, code))["raw_orders"]["dataset"] == "main_raw"

    def test_in_the_configuration(self, shop):
        """D-ad: ``.dlt/config.toml`` in the script's folder or above it, ``heuristic``, since an
        environment variable comes first when it runs."""
        config = '[pipelines.shop]\ndataset_name = "main_raw"\n'
        scan = read(shop, {SCRIPT: pipeline(DUCKDB), "load/.dlt/config.toml": config})
        found = resources(scan)["raw_orders"]
        assert (found["dataset"], found["confidence"]) == ("main_raw", "heuristic")
        assert found["dataset_notes"] == [
            "its dataset_name is from load/.dlt/config.toml, which an environment variable may "
            "override"
        ]
        assert pipelines(scan)["shop"]["config_paths"] == ["load/.dlt/config.toml"]
        assert "load/.dlt/config.toml" in scan["hashes"]

    def test_the_nearest_configuration_above_the_script(self, shop):
        config = 'dataset_name = "main_raw"\n'
        scan = read(shop, {SCRIPT: pipeline(DUCKDB), ".dlt/config.toml": config})
        assert resources(scan)["raw_orders"]["dataset"] == "main_raw"

    def test_the_pipeline_s_own_section_comes_first(self, shop):
        config = 'dataset_name = "other"\n[pipelines.shop]\ndataset_name = "main_raw"\n'
        scan = read(shop, {SCRIPT: pipeline(DUCKDB), "load/.dlt/config.toml": config})
        assert resources(scan)["raw_orders"]["dataset"] == "main_raw"

    def test_the_configuration_names_the_pipeline_too(self, shop):
        config = 'pipeline_name = "shop"\ndestination_type = "duckdb"\n'
        code = pipeline('dataset_name="main_raw"')
        scan = read(shop, {SCRIPT: code, "load/.dlt/config.toml": config})
        [found] = scan["pipelines"]
        assert (found["key"], found["named"]) == ("shop", "config")
        assert found["notes"] == [
            "its name is from load/.dlt/config.toml, which an environment variable may override"
        ]
        # Its dataset and its tables are the code's
        assert resources(scan)["raw_orders"]["confidence"] == "declared"
        assert runs(scan)[0]["destination"] == "duckdb"

    def test_dlt_s_default(self, shop):
        found = resources(read(shop, pipeline(DUCKDB)))["raw_orders"]
        assert (found["dataset"], found["confidence"]) == ("shop_dataset", "heuristic")
        assert found["dataset_notes"] == ["its dataset is dlt's default, shop_dataset"]

    def test_a_layout_is_applied(self, shop):
        config = 'dataset_name_layout = "dev_%s"\n'
        code = pipeline(f'{DUCKDB}, dataset_name="raw"')
        found = resources(read(shop, {SCRIPT: code, "load/.dlt/config.toml": config}))
        assert found["raw_orders"]["dataset"] == "dev_raw"

    def test_it_is_normalised(self, shop):
        code = pipeline(f'{DUCKDB}, dataset_name="Main Raw"')
        assert resources(read(shop, code))["raw_orders"]["dataset"] == "main_raw"

    def test_dev_mode_is_an_unknown(self, shop):
        scan = read(shop, pipeline(f'{DUCKDB}, dataset_name="main_raw", dev_mode=True'))
        assert resources(scan)["raw_orders"]["dataset"] is None
        assert ("not_literal", "the pipeline runs with dev_mode, which gives each run a dataset "
                "of its own") in reasons(scan)  # fmt: skip

    def test_one_that_is_not_known(self, shop):
        scan = read(shop, pipeline(f"{DUCKDB}, dataset_name=os.environ['DATASET']"))
        assert resources(scan)["raw_orders"]["dataset"] is None
        [(category, why)] = reasons(scan)
        assert category == "not_literal" and why.startswith("the dataset_name=")

    def test_a_schema_other_than_the_default_with_use_single_dataset_false(self, shop):
        config = "use_single_dataset = false\n"
        code = (
            RESOURCES
            + """

@dlt.source
def first():
    return orders


@dlt.source
def second():
    return raw_customers


pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run([first(), second()])
"""
        )
        found = resources(read(shop, {SCRIPT: code, "load/.dlt/config.toml": config}))
        assert found["raw_orders"]["dataset"] == "main_raw"
        assert found["raw_customers"]["dataset"] == "main_raw_second"

    def test_secrets_and_the_environment_are_never_read(self, shop, monkeypatch):
        monkeypatch.setenv("PIPELINES__SHOP__DATASET_NAME", "from_the_environment")
        monkeypatch.setenv("DATASET_NAME", "from_the_environment")
        files = {
            SCRIPT: pipeline(DUCKDB),
            "load/.dlt/secrets.toml": '[pipelines.shop]\ndataset_name = "secret"\n',
            "load/.env": "DATASET_NAME=from_dotenv\n",
        }
        scan = read(shop, files)
        assert resources(scan)["raw_orders"]["dataset"] == "shop_dataset"
        assert not any("secrets" in path or ".env" in path for path in scan["hashes"])


class TestTable:
    """D-aa: the resource's ``table_name`` or a later ``apply_hints``, or else ``table_name`` on
    ``run``, or else the resource's name."""

    def test_the_resource_s_name(self, shop):
        found = resources(read(shop, SHOP))
        assert {k: v["table"] for k, v in found.items()} == {
            "raw_orders": "raw_orders",
            "raw_customers": "raw_customers",
        }
        assert found["raw_orders"]["line"] == 4  # its decorator's

    def test_the_resource_s_table_name(self, shop):
        code = RESOURCES.replace('name="raw_orders"', 'name="orders", table_name="raw_orders"')
        found = resources(read(shop, pipeline(DUCKDB, head=code)))
        assert found["orders"]["table"] == "raw_orders"

    def test_apply_hints(self, shop):
        code = pipeline(DUCKDB, 'orders.apply_hints(table_name="Orders Raw")')
        assert resources(read(shop, code))["raw_orders"]["table"] == "orders_raw"

    def test_on_run(self, shop):
        """dlt applies it to every resource of the run, over the resource's own."""
        code = pipeline(DUCKDB, 'orders, table_name="loaded"')
        assert resources(read(shop, code))["raw_orders"]["table"] == "loaded"

    def test_with_name(self, shop):
        code = pipeline(DUCKDB, 'raw_customers.with_name("raw_orders")')
        found = resources(read(shop, code))
        assert found["raw_orders"]["table"] == "raw_orders"

    def test_a_function_is_an_unknown(self, shop):
        code = RESOURCES.replace('name="raw_orders"', 'table_name=lambda row: row["kind"]')
        scan = read(shop, pipeline(DUCKDB, "orders", head=code))
        [(category, why)] = reasons(scan)
        assert category == "not_literal"
        assert "its table_name is a function, so its tables are known only when it runs" in why

    def test_with_table_name_is_an_unknown(self, shop):
        code = """
import dlt


@dlt.resource
def events():
    for row in rows():
        yield dlt.mark.with_table_name(row, row["kind"])
"""
        scan = read(shop, pipeline(DUCKDB, "events", head=code))
        assert any(
            "names its tables with dlt.mark.with_table_name(), so they are known only when it "
            "runs" in why
            for _, why in reasons(scan)
        )

    def test_a_resource_made_by_calling_dlt_resource(self, shop):
        code = """
import dlt

orders = dlt.resource([{"id": 1}], name="raw_orders")
"""
        found = resources(read(shop, pipeline(DUCKDB, "orders", head=code)))
        assert found["raw_orders"]["table"] == "raw_orders"


class TestSources:
    def test_a_source_s_resources(self, shop):
        assert set(resources(read(shop, SHOP))) == {"raw_orders", "raw_customers"}

    def test_a_source_that_yields_its_resources(self, shop):
        code = pipeline(DUCKDB, head=RESOURCES).replace(
            "return orders, raw_customers", "yield orders\n    yield raw_customers"
        )
        assert set(resources(read(shop, code))) == {"raw_orders", "raw_customers"}

    def test_with_resources(self, shop):
        code = pipeline(DUCKDB, 'shop().with_resources("raw_customers")')
        assert set(resources(read(shop, code))) == {"raw_customers"}

    def test_a_transformer(self, shop):
        code = (
            RESOURCES
            + """

@dlt.transformer(data_from=orders, table_name="raw_order_items")
def items(order):
    yield order["items"]
"""
        )
        found = resources(read(shop, pipeline(DUCKDB, "orders | items", head=code)))
        assert found["items"]["table"] == "raw_order_items"
        assert found["items"]["kind"] == "transformer"

    def test_a_source_s_max_table_nesting(self, shop):
        code = pipeline(DUCKDB).replace("@dlt.source\n", "@dlt.source(max_table_nesting=0)\n")
        assert resources(read(shop, code))["raw_orders"]["max_table_nesting"] == 0

    def test_a_source_from_another_module(self, shop):
        files = {
            "load/sources/shop.py": RESOURCES
            + "\n\n@dlt.source\ndef shop():\n    return orders, raw_customers\n",
            SCRIPT: """
                import dlt
                from sources.shop import shop

                dlt.pipeline("shop", destination="duckdb", dataset_name="main_raw").run(shop())
            """,
        }
        scan = read(shop, files)
        assert set(resources(scan)) == {"raw_orders", "raw_customers"}
        assert {"load/sources/shop.py", SCRIPT} <= set(scan["hashes"])


class TestVerifiedSources:
    """``rest_api_source`` and ``sql_database``, read where their configuration is literal."""

    def test_rest_api_source(self, shop):
        code = """
import dlt
from dlt.sources.rest_api import rest_api_source

source = rest_api_source({
    "client": {"base_url": "https://api.example.com/"},
    "resources": [
        "raw_orders",
        {"name": "customers", "table_name": "raw_customers", "endpoint": "customers"},
    ],
})
pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run(source)
"""
        found = resources(read(shop, code))
        assert {k: v["table"] for k, v in found.items()} == {
            "raw_orders": "raw_orders",
            "customers": "raw_customers",
        }

    def test_a_rest_api_config_that_is_not_literal(self, shop):
        code = """
import dlt
from dlt.sources.rest_api import rest_api_source

pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run(rest_api_source(load_config()))
"""
        assert any(
            why.startswith("the REST API's resources are not known")
            for _, why in reasons(read(shop, code))
        )

    def test_sql_database_with_table_names(self, shop):
        code = """
import dlt
from dlt.sources.sql_database import sql_database

source = sql_database(schema="shop", table_names=["raw_orders", "raw_customers"])
pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run(source)
"""
        found = resources(read(shop, code))
        assert {k: v["table"] for k, v in found.items()} == {
            "raw_orders": "raw_orders",
            "raw_customers": "raw_customers",
        }

    def test_sql_database_without_them(self, shop):
        code = """
import dlt
from dlt.sources.sql_database import sql_database

pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run(sql_database())
"""
        [found] = resources(read(shop, code)).values()
        assert found["kind"] == "all_tables" and found["dataset"] == "main_raw"
        assert "all_tables" in found

    def test_sql_table(self, shop):
        code = """
import dlt
from dlt.sources.sql_database import sql_table

pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run(sql_table(table="raw_orders", schema="shop"))
"""
        assert resources(read(shop, code))["raw_orders"]["table"] == "raw_orders"


class TestNaming:
    """The naming convention, from the configuration or the destination, normalises both the
    dataset and the table."""

    @pytest.mark.parametrize(
        "convention, table, sensitive",
        [
            ("snake_case", "raw_orders_x", False),
            ("duck_case", "Raw-Orders X", True),
            ("direct", "Raw-Orders X", True),
            ("sql_cs_v1", "Raw_Orders_X", True),
            ("sql_ci_v1", "raw_orders_x", False),
            ("s3_tables", "raw_orders_x", False),
        ],
    )
    def test_from_the_configuration(self, shop, convention, table, sensitive):
        config = f'[schema]\nnaming = "{convention}"\n'
        # Athena takes 255 characters, as s3_tables needs
        athena = 'pipeline_name="shop", destination="athena", dataset_name="main_raw"'
        code = pipeline(athena, 'orders, table_name="Raw-Orders X"')
        scan = read(shop, {SCRIPT: code, "load/.dlt/config.toml": config})
        [run] = runs(scan)
        assert resources(scan)["raw_orders"]["table"] == table
        assert run["case_sensitive"] is sensitive

    def test_one_dlt_refuses_with_the_destination_is_an_unknown(self, shop):
        config = '[schema]\nnaming = "s3_tables"\n'
        code = pipeline(f'{DUCKDB}, dataset_name="main_raw"')
        scan = read(shop, {SCRIPT: code, "load/.dlt/config.toml": config})
        assert resources(scan) == {}
        assert reasons(scan) == [
            (
                "not_literal",
                "dlt refuses the naming convention s3_tables with the destination duckdb",
            )
        ]

    def test_from_the_destination_s_factory(self, shop):
        code = pipeline(
            'pipeline_name="shop", dataset_name="main_raw", '
            'destination=dlt.destinations.duckdb(naming_convention="sql_cs_v1")',
            'orders, table_name="Raw Orders"',
        )
        assert resources(read(shop, code))["raw_orders"]["table"] == "Raw_Orders"

    def test_the_project_s_own_is_an_unknown(self, shop):
        config = '[schema]\nnaming = "my_project.naming"\n'
        code = pipeline(f'{DUCKDB}, dataset_name="main_raw"')
        scan = read(shop, {SCRIPT: code, "load/.dlt/config.toml": config})
        assert (
            "not_literal",
            "the naming convention my_project.naming is the project's own, so its tables' names "
            "are not known",
        ) in reasons(scan)

    def test_a_long_name_is_shortened_for_postgres(self, shop):
        long = "a_very_long_resource_name_that_goes_on_" * 3
        code = pipeline(
            'pipeline_name="shop", destination="postgres", dataset_name="main_raw"',
            f'orders, table_name="{long}"',
        )
        table = resources(read(shop, code))["raw_orders"]["table"]
        assert table == "a_very_long_resource_name_thasqjbuw_resource_name_that_goes_onx"


class TestDestinations:
    def test_filesystem_loads_no_table(self, shop):
        scan = read(shop, pipeline('pipeline_name="shop", destination="filesystem"'))
        [run] = runs(scan)
        assert run["unlinked"] == "the destination filesystem loads no table dbt reads"

    def test_a_custom_destination_is_named_by_its_function(self, shop):
        """LP-raph: a reverse ETL's ``@dlt.destination`` hands each batch to the project's code.
        The reason named it "the destination destination", which read as a variable's name."""
        head = (
            RESOURCES
            + """

@dlt.destination(name="hubspot_api", batch_size=20)
def hubspot_api_destination(items, table):
    pass
"""
        )
        code = pipeline(
            'pipeline_name="shop", destination=hubspot_api_destination, dataset_name="sync"',
            head=head,
        )
        [run] = runs(read(shop, code))
        assert run["destination"] == "destination"
        assert run["unlinked"] == (
            "the custom destination made with @dlt.destination on hubspot_api_destination() "
            "hands each batch to the project's own code, and loads no table dbt reads"
        )

    def test_a_destination_from_the_configuration(self, shop):
        config = '[pipelines.shop]\ndestination_type = "filesystem"\n'
        code = pipeline('pipeline_name="shop", dataset_name="main_raw"')
        scan = read(shop, {SCRIPT: code, "load/.dlt/config.toml": config})
        assert runs(scan)[0]["destination"] == "filesystem"

    def test_one_that_is_not_known_is_noted(self, shop):
        code = pipeline('pipeline_name="shop", destination=pick(), dataset_name="main_raw"')
        [run] = runs(read(shop, "def pick(): ...\n" + code))
        assert run["destination"] is None
        assert run["notes"] == [
            "its destination is not known, so its tables are named in snake case, at any length, "
            "as dlt names them by default"
        ]


class TestLoops:
    def test_a_pipeline_for_each_name_in_a_list(self, shop):
        code = (
            RESOURCES
            + """

for name in ["first", "second"]:
    dlt.pipeline(pipeline_name=name, destination="duckdb", dataset_name="main_raw").run(orders)
"""
        )
        assert set(pipelines(read(shop, code))) == {"first", "second"}

    def test_a_run_in_a_function_nothing_calls(self, shop):
        code = (
            RESOURCES
            + """

def load():
    pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
    pipeline.run([orders, raw_customers])
"""
        )
        [run] = runs(read(shop, code))
        assert run["uncalled"] is True
        assert run["notes"] == [f"loaded in load(), which nothing in {SCRIPT} calls"]


class TestRunner:
    """``dlt.dbt.package(pipeline, location)``: its commands, read by the shared pieces."""

    def runner(self, shop, code: str) -> dict:
        [found] = pipelines(read(shop, SHOP + code))["shop"]["runners"]
        return found

    def test_run_all_in_the_workspace_s_project(self, shop):
        found = self.runner(shop, 'dlt.dbt.package(pipeline, "..").run_all()\n')
        assert found["folder"] == "impact_shop" and found["unknowns"] == []
        assert [r["command"] for r in found["runs"]] == [
            "dbt deps",
            "dbt seed",
            "dbt run --fail-fast",
        ]
        assert len(found["runs"][2]["resolved_nodes"]) == 8  # every model

    def test_run_with_its_parameters(self, shop):
        code = 'runner = dlt.dbt.package(pipeline, "..")\nrunner.run(["--select", "orders"])\n'
        [run] = self.runner(shop, code)["runs"]
        assert run["command"] == "dbt run --select orders"
        assert run["resolved_nodes"] == ["model.impact_shop.orders"]

    def test_from_a_git_url(self, shop):
        code = 'dlt.dbt.package(pipeline, "https://github.com/example/shop_dbt.git").run_all()\n'
        found = self.runner(shop, code)
        assert found["folder"] == "shop_dbt" and found["runs"] == []
        [unknown] = found["unknowns"]
        assert unknown["category"] == "remote_manifest"
        assert "is cloned from https://github.com/example/shop_dbt.git" in unknown["reason"]

    def test_a_location_that_is_not_known(self, shop):
        found = self.runner(shop, "dlt.dbt.package(pipeline, where()).run_all()\n")
        [unknown] = found["unknowns"]
        assert unknown["reason"].startswith("the dbt project's package_location=")


class TestMoreOfDlt:
    """The rest of dlt's API that names what a run loads."""

    def test_dlt_run(self, shop):
        code = RESOURCES + '\ndlt.run(orders, destination="duckdb", dataset_name="main_raw")\n'
        found = resources(read(shop, code), "dlt_shop")["raw_orders"]
        assert (found["dataset"], found["table"]) == ("main_raw", "raw_orders")

    def test_extract(self, shop):
        code = pipeline(f'{DUCKDB}, dataset_name="main_raw"').replace(
            "pipeline.run(", "pipeline.extract("
        )
        assert set(resources(read(shop, code))) == {"raw_orders", "raw_customers"}

    def test_a_resource_made_from_a_function_by_a_call(self, shop):
        code = """
import dlt


def rows():
    yield []


orders = dlt.resource(rows, name="raw_orders")
"""
        found = resources(read(shop, pipeline(DUCKDB, "orders", head=code)))
        assert found["raw_orders"]["table"] == "raw_orders"

    def test_a_source_s_resource_by_its_name(self, shop):
        code = pipeline(DUCKDB, 'shop().resources["raw_customers"]')
        assert set(resources(read(shop, code))) == {"raw_customers"}
        code = pipeline(DUCKDB, "shop().raw_orders")
        assert set(resources(read(shop, code))) == {"raw_orders"}

    def test_add_limit_keeps_the_source(self, shop):
        code = pipeline(DUCKDB, "shop().add_limit(10)")
        assert set(resources(read(shop, code))) == {"raw_orders", "raw_customers"}

    def test_max_table_nesting_set_on_the_resource(self, shop):
        code = pipeline(DUCKDB, "orders").replace(
            "pipeline = dlt.pipeline", "orders.max_table_nesting = 1\npipeline = dlt.pipeline"
        )
        assert resources(read(shop, code))["raw_orders"]["max_table_nesting"] == 1

    def test_a_source_s_name(self, shop):
        """A schema of its own: with ``use_single_dataset`` false, its dataset is suffixed."""
        config = "use_single_dataset = false\n"
        code = pipeline(f'{DUCKDB}, dataset_name="main_raw"', "[orders, shop()]").replace(
            "@dlt.source\n", '@dlt.source(name="crm")\n'
        )
        found = resources(read(shop, {SCRIPT: code, "load/.dlt/config.toml": config}))
        assert found["raw_customers"]["dataset"] == "main_raw_crm"

    def test_a_source_that_yields_in_a_loop_it_cannot_run(self, shop):
        code = """
import dlt


@dlt.source
def shop(names):
    for name in names:
        yield dlt.resource([], name=name)


dlt.pipeline("shop", destination="duckdb", dataset_name="main_raw").run(shop(load_names()))
"""
        assert any(
            "the source shop(): resources made a dynamic number of times" in why
            for _, why in reasons(read(shop, code))
        )

    def test_a_source_that_yields_in_a_literal_loop(self, shop):
        code = """
import dlt


@dlt.source
def shop():
    for name in ["raw_orders", "raw_customers"]:
        yield dlt.resource([], name=name)


dlt.pipeline("shop", destination="duckdb", dataset_name="main_raw").run(shop())
"""
        assert set(resources(read(shop, code))) == {"raw_orders", "raw_customers"}

    def test_an_attached_pipeline_is_an_unknown(self, shop):
        code = RESOURCES + '\ndlt.attach("shop").run(orders)\n'
        assert any(
            "the pipeline dlt.attach() gives is restored from its state when it runs" in why
            for _, why in reasons(read(shop, code))
        )

    def test_a_destination_factory(self, shop):
        code = pipeline(
            'pipeline_name="shop", dataset_name="main_raw", '
            'destination=dlt.destinations.filesystem(bucket_url="s3://bucket")'
        )
        [run] = runs(read(shop, code))
        assert run["destination"] == "filesystem" and "unlinked" in run

    def test_a_custom_destination(self, shop):
        code = pipeline('pipeline_name="shop", dataset_name="main_raw", destination=sink').replace(
            "@dlt.source\n",
            "@dlt.destination(batch_size=10)\ndef sink(items, table):\n    pass\n\n\n@dlt.source\n",
        )
        [run] = runs(read(shop, code))
        assert run["destination"] == "destination" and "unlinked" in run

    def test_rest_api_and_its_resources(self, shop):
        code = """
import dlt
from dlt.sources.rest_api import rest_api, rest_api_resources

config = {"client": {"base_url": "https://api.example.com/"}, "resources": ["raw_orders"]}
source = rest_api(client=config["client"], resources=["raw_customers"])
pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")
pipeline.run(source)
pipeline.run(rest_api_resources(config))
"""
        assert set(resources(read(shop, code))) == {"raw_orders", "raw_customers"}

    def test_rest_api_resource_defaults_are_kept(self, shop):
        code = """
import dlt
from dlt.sources.rest_api import rest_api_source

source = rest_api_source({
    "client": {"base_url": "https://api.example.com/"},
    "resource_defaults": {"max_table_nesting": 0},
    "resources": [{"name": "raw_orders", "endpoint": {"path": "orders"}}],
})
dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw").run(source)
"""
        assert resources(read(shop, code))["raw_orders"]["max_table_nesting"] == 0

    def test_a_pipeline_s_name_attribute(self, shop):
        code = pipeline(f'{DUCKDB}, dataset_name="main_raw"') + (
            "\nagain = dlt.pipeline(pipeline_name=pipeline.pipeline_name, destination='duckdb')\n"
        )
        assert list(pipelines(read(shop, code))) == ["shop"]
