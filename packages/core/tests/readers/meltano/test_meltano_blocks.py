"""What one block loads: its extractor's streams, by its selection or a catalog, after any stream
maps, each in the table its loader's rule gives (D-ag); a wildcard with no catalog (D-ab); and an
extractor that no job or schedule runs (D-af)."""

from __future__ import annotations

import json

import pytest
from meltano_support import (
    DUCKDB,
    EL,
    HOME,
    PROJECT,
    TAP,
    job,
    lock,
    make_shop,
    notes,
    pipelines,
    project,
    read,
    reasons,
    streams,
    tasks,
)

DAILY = job("tap-csv target-duckdb")
ORDERS = ["main_raw", "raw_orders"]
CUSTOMERS = ["main_raw", "raw_customers"]
SNOWFLAKE = {"name": "target-snowflake", "variant": "meltanolabs", "config": {"schema": "main_raw"}}
SNOWFLAKE_EL = "tap-csv-to-target-snowflake"


@pytest.fixture
def shop(tmp_path):
    return make_shop(tmp_path / "shop")


def tap(**extras):
    return {**TAP, **extras}


def catalog(*names, **metadata):
    entries = []
    for name in names:
        entry = {"tap_stream_id": name, "stream": name, "schema": {}}
        if name in metadata:
            entry["metadata"] = [{"breadcrumb": [], "metadata": metadata[name]}]
        entries.append(entry)
    return json.dumps({"streams": entries}, indent=2)


class TestSelection:
    def test_names_and_where_they_are(self, shop):
        scan = read(shop, project(jobs=(DAILY,)))
        found = tasks(scan)[EL]["streams"]
        assert [(s["stream"], s["file"], s["line"]) for s in found] == [
            ("raw_orders", PROJECT, 7),
            ("raw_customers", PROJECT, 8),
        ]

    def test_an_excluded_property_keeps_its_stream(self, shop):
        text = project(
            extractors=(tap(select=["raw_orders.*", "!raw_orders.secret"]),), jobs=(DAILY,)
        )
        assert streams(read(shop, text)) == {"raw_orders": (ORDERS, "inferred")}

    def test_metadata_selects_a_stream(self, shop):
        metadata = {"raw_customers": {"selected": True}}
        text = project(extractors=(tap(select=["raw_orders.*"], metadata=metadata),), jobs=(DAILY,))
        assert set(streams(read(shop, text))) == {"raw_orders", "raw_customers"}

    def test_select_filter(self, shop):
        text = project(extractors=(tap(select_filter=["raw_orders"]),), jobs=(DAILY,))
        assert set(streams(read(shop, text))) == {"raw_orders"}

    @pytest.mark.parametrize("key", ["select", "select_filter"])
    def test_one_that_is_not_a_list(self, shop, key):
        text = project(extractors=(tap(**{key: "raw_orders.*"}),), jobs=(DAILY,))
        scan = read(shop, text, valid=False)
        assert (
            "not_literal",
            f"the extractor tap-csv's {key} is not a list of patterns",
        ) in reasons(scan)


class TestWildcards:
    """D-ab: a wildcard with no catalog read loads every dbt source in the loader's schema."""

    def test_every_table_in_the_schema(self, shop):
        text = project(extractors=(tap(select=["*.*", "!raw_customers.*"]),), jobs=(DAILY,))
        [pending] = tasks(read(shop, text))[EL]["all_tables"]
        assert pending == {
            "schema": "main_raw",
            "database": None,
            "except": ["raw_customers"],
            "why": "the extractor tap-csv selects *.*, so its streams are known only from the "
            "tap's catalog",
            "file": PROJECT,
            "line": 6,
            "notes": [],
        }

    def test_and_a_name_beside_it(self, shop):
        text = project(extractors=(tap(select=["raw_orders.*", "raw_*.*"]),), jobs=(DAILY,))
        found = tasks(read(shop, text))[EL]
        assert [s["stream"] for s in found["streams"]] == ["raw_orders"]
        assert found["all_tables"][0]["why"].startswith("the extractor tap-csv selects raw_*.*")

    def test_with_no_schema_for_every_stream(self, shop):
        """PipelineWise's schema_mapping maps each stream's schema: it depends on the name."""
        duckdb = {
            **DUCKDB,
            "config": {
                "default_target_schema": "main_raw",
                "schema_mapping": {"public": {"target_schema": "x"}},
            },
        }
        text = project(extractors=(tap(select=["*.*"]),), loaders=(duckdb,), jobs=(DAILY,))
        scan = read(shop, text)
        assert tasks(scan)[EL]["all_tables"] == []
        assert reasons(scan) == [
            (
                "not_literal",
                "the extractor tap-csv selects *.*, so its streams are known only from the tap's "
                "catalog, and the schema its loader writes them to depends on each stream's name",
            )
        ]

    def test_snowflake_s_database(self, shop):
        loader = {**SNOWFLAKE, "config": {"schema": "main_raw", "database": "shop"}}
        text = project(
            extractors=(tap(select=["*.*"]),),
            loaders=(loader,),
            jobs=(job("tap-csv target-snowflake"),),
        )
        [pending] = tasks(read(shop, text))[SNOWFLAKE_EL]["all_tables"]
        assert (pending["schema"], pending["database"]) == ("MAIN_RAW", "SHOP")


class TestCatalog:
    def test_its_selected_streams(self, shop):
        files = {
            PROJECT: project(extractors=(tap(catalog="catalog.json"),), jobs=(DAILY,)),
            f"{HOME}/catalog.json": catalog(
                "raw_orders",
                "raw_customers",
                "raw_payments",
                raw_customers={"selected": True},
                raw_payments={"inclusion": "available", "selected": False},
            ),
        }
        scan = read(shop, files)
        found = tasks(scan)[EL]["streams"]
        assert [(s["stream"], s["file"], s["line"], s["confidence"]) for s in found] == [
            ("raw_orders", f"{HOME}/catalog.json", 4, "inferred"),
            ("raw_customers", f"{HOME}/catalog.json", 9, "inferred"),
        ]
        assert f"selected in the catalog {HOME}/catalog.json" in notes(scan)
        assert f"{HOME}/catalog.json" in scan["hashes"]
        assert pipelines(scan)["job/daily"]["config_paths"][-1] == f"{HOME}/catalog.json"

    def test_its_select_filter_is_still_applied(self, shop):
        files = {
            PROJECT: project(
                extractors=(tap(catalog="catalog.json", select_filter=["raw_orders"]),),
                jobs=(DAILY,),
            ),
            f"{HOME}/catalog.json": catalog("raw_orders", "raw_customers"),
        }
        assert set(streams(read(shop, files))) == {"raw_orders"}

    @pytest.mark.parametrize(
        "path, note",
        [
            ("missing.json", f"the catalog, {HOME}/missing.json, is not in the workspace"),
            ("../../outside.json", "the catalog, ../../outside.json, is not in the workspace"),
            (
                ".meltano/run/catalog.json",
                f"the catalog, {HOME}/.meltano/run/catalog.json, is in a hidden folder, not read",
            ),
            ("$CATALOG_PATH", "the catalog is $CATALOG_PATH, which comes from the shell or .env"),
            (
                "not-a-catalog.json",
                f"the catalog, {HOME}/not-a-catalog.json, is not a Singer catalog",
            ),
        ],
    )
    def test_one_that_is_not_read(self, shop, path, note):
        files = {
            PROJECT: project(extractors=(tap(catalog=path),), jobs=(DAILY,)),
            f"{HOME}/.meltano/run/catalog.json": catalog("raw_orders"),
            f"{HOME}/not-a-catalog.json": "[]",
        }
        scan = read(shop, files)
        found = tasks(scan)[EL]
        assert found["streams"] == [] and note in found["notes"]
        [pending] = found["all_tables"]
        assert pending["why"] == (
            "the extractor tap-csv's catalog is not read, and its streams are known only from it"
        )
        assert f"{HOME}/.meltano/run/catalog.json" not in scan["hashes"]

    def test_one_that_cannot_be_parsed(self, shop):
        files = {
            PROJECT: project(extractors=(tap(catalog="catalog.json"),), jobs=(DAILY,)),
            f"{HOME}/catalog.json": '{"streams": [',
        }
        [unknown] = read(shop, files)["unknowns"]
        assert (unknown["category"], unknown["file"]) == ("syntax_error", f"{HOME}/catalog.json")


class TestMaps:
    def test_the_extractor_s_own(self, shop):
        maps = {"orders": {"__alias__": "raw_orders"}, "secrets": None}
        extractor = tap(select=["orders.*", "secrets.*"], config={"stream_maps": maps})
        scan = read(shop, project(extractors=(extractor,), jobs=(DAILY,)))
        assert streams(scan) == {"raw_orders": (ORDERS, "inferred")}
        assert "the stream orders is raw_orders after the extractor tap-csv's maps" in notes(scan)

    def test_an_sdk_loader_s(self, shop):
        """target-snowflake applies stream maps of its own config; a PipelineWise target not."""
        loader = {
            **SNOWFLAKE,
            "config": {"schema": "main_raw", "stream_maps": {"raw_orders": None}},
        }
        text = project(loaders=(loader,), jobs=(job("tap-csv target-snowflake"),))
        assert set(streams(read(shop, text), task=SNOWFLAKE_EL)) == {"raw_customers"}
        duckdb = {
            **DUCKDB,
            "config": {"default_target_schema": "main_raw", "stream_maps": {"raw_orders": None}},
        }
        text = project(loaders=(duckdb,), jobs=(DAILY,))
        assert set(streams(read(shop, text))) == {"raw_orders", "raw_customers"}

    def test_a_mapper_s_own_config(self, shop):
        mapper = {
            "name": "meltano-map-transformer",
            "variant": "meltano",
            "config": {"stream_maps": {"raw_customers": None}},
        }
        text = project(
            mappers=(mapper,), jobs=(job("tap-csv meltano-map-transformer target-duckdb"),)
        )
        assert set(streams(read(shop, text))) == {"raw_orders"}

    def test_a_mapper_that_is_not_read(self, shop):
        """A mapping with no stream_maps: what it does is not known, so its streams are kept, as
        a guess."""
        mapper = {
            "name": "meltano-map-transformer",
            "variant": "meltano",
            "mappings": [{"name": "hash", "config": {"x": 1}}],
        }
        text = project(mappers=(mapper,), jobs=(job("tap-csv hash target-duckdb"),))
        scan = read(shop, text)
        assert streams(scan) == {
            "raw_orders": (ORDERS, "heuristic"),
            "raw_customers": (CUSTOMERS, "heuristic"),
        }
        assert reasons(scan) == [
            (
                "call_not_followed",
                "the mapper hash (meltano-map-transformer) is not read, so what it does to the "
                "streams is not known; they are taken to keep their names",
            )
        ]

    def test_maps_that_are_not_literal(self, shop):
        extractor = tap(config={"stream_maps": "$STREAM_MAPS"})
        scan = read(shop, project(extractors=(extractor,), jobs=(DAILY,)))
        assert streams(scan) == {}
        assert reasons(scan) == [
            (
                "not_literal",
                "the stream maps of the extractor tap-csv are not literal, so its streams are not "
                "known",
            )
        ]

    def test_an_alias_that_is_evaluated(self, shop):
        maps = {"raw_orders": {"__alias__": "config['prefix'] + 'orders'"}}
        scan = read(shop, project(extractors=(tap(config={"stream_maps": maps}),), jobs=(DAILY,)))
        assert set(streams(scan)) == {"raw_customers"}
        assert reasons(scan)[0][0] == "not_literal"


class TestLoaders:
    def test_one_whose_naming_is_not_read(self, shop):
        postgres = {"name": "target-postgres", "variant": "meltanolabs"}
        scan = read(shop, project(loaders=(postgres,), jobs=(job("tap-csv target-postgres"),)))
        found = tasks(scan)["tap-csv-to-target-postgres"]
        assert found["streams"] == []
        assert reasons(scan) == [
            (
                "call_not_followed",
                "the loader target-postgres is target-postgres, variant meltanolabs, whose naming "
                "of tables is not read; the loaders read are MeltanoLabs' target-snowflake and "
                "target-duckdb, z3z1ma's target-bigquery and transferwise's "
                "pipelinewise-target-snowflake",
            )
        ]

    def test_a_custom_loader(self, shop):
        loader = {"name": "target-shop", "namespace": "target_shop"}
        scan = read(shop, project(loaders=(loader,), jobs=(job("tap-csv target-shop"),)))
        assert "target-shop, with no variant" in reasons(scan)[0][1]

    def test_a_stream_it_cannot_name(self, shop):
        """No default_target_schema, in meltano.yml or the lock file: a stream with no schema
        stops a PipelineWise target."""
        duckdb = {**DUCKDB, "config": {"schema_mapping": {"public": {"target_schema": "main_raw"}}}}
        extractor = tap(select=["public-raw_orders.*", "raw_customers.*"])
        files = {
            PROJECT: project(extractors=(extractor,), loaders=(duckdb,), jobs=(DAILY,)),
            **dict([lock("loaders", "target-duckdb", "meltanolabs", settings=[])]),
        }
        scan = read(shop, files)
        assert streams(scan) == {"public-raw_orders": (ORDERS, "inferred")}
        [unknown] = tasks(scan)[EL]["unknowns"]
        assert (unknown["category"], unknown["line"]) == ("not_literal", 8)
        assert unknown["reason"] == (
            "the stream raw_customers: neither default_target_schema nor schema_mapping gives a "
            "schema for the stream, so the loader stops on it"
        )

    def test_snowflake_s_database_from_the_shell(self, shop):
        loader = {**SNOWFLAKE, "config": {"schema": "main_raw", "database": "$SF_DATABASE"}}
        scan = read(shop, project(loaders=(loader,), jobs=(job("tap-csv target-snowflake"),)))
        assert streams(scan, task=SNOWFLAKE_EL)["raw_orders"] == (
            ["MAIN_RAW", "RAW_ORDERS"],
            "inferred",
        )
        assert (
            "the loader's database is $SF_DATABASE, which is not read, so tables are matched by "
            "their schema and name"
        ) in notes(scan, task=SNOWFLAKE_EL)

    @pytest.mark.parametrize(
        "written, table", [(True, "RAW_ORDERS"), ("true", "RAW_ORDERS"), (False, "RAW_ORDERS")]
    )
    def test_use_raw_stream_names(self, shop, written, table):
        loader = {**SNOWFLAKE, "config": {"schema": "main_raw", "use_raw_stream_names": written}}
        scan = read(
            shop, project(loaders=(loader,), jobs=(job("tap-csv target-snowflake"),)), valid=False
        )
        assert streams(scan, task=SNOWFLAKE_EL)["raw_orders"] == (["MAIN_RAW", table], "inferred")

    def test_use_raw_stream_names_on_a_database_tap_s_name(self, shop):
        loader = {**SNOWFLAKE, "config": {"use_raw_stream_names": True}}
        extractor = tap(select=["main_raw-raw_orders.*"])
        text = project(
            extractors=(extractor,), loaders=(loader,), jobs=(job("tap-csv target-snowflake"),)
        )
        assert streams(read(shop, text), task=SNOWFLAKE_EL) == {
            "main_raw-raw_orders": (["MAIN_RAW", "MAIN_RAW_RAW_ORDERS"], "inferred")
        }


class TestNotRun:
    """D-af: an extractor that no job or schedule runs."""

    def test_paired_with_the_one_loader(self, shop):
        scan = read(shop, project())
        found = pipelines(scan)["plugins"]
        assert (found["names"], found["subkind"], found["file"]) == (
            [HOME, "plugins"],
            "project",
            PROJECT,
        )
        assert streams(scan, "plugins") == {
            "raw_orders": (ORDERS, "heuristic"),
            "raw_customers": (CUSTOMERS, "heuristic"),
        }
        assert (
            "nothing in the project says that tap-csv runs: no job or schedule runs it, so it is "
            "paired with the project's loader target-duckdb"
        ) in notes(scan, "plugins")

    def test_with_several_loaders(self, shop):
        snowflake = {**SNOWFLAKE, "config": {"schema": "main_raw"}}
        scan = read(shop, project(loaders=(DUCKDB, snowflake)))
        found = pipelines(scan)["plugins"]
        assert found["tasks"] == []
        assert [(u["category"], u["reason"]) for u in found["unknowns"]] == [
            (
                "not_literal",
                "no job or schedule runs the extractor tap-csv, and the project has several "
                "loaders, target-duckdb, target-snowflake, so which of them loads its streams is "
                "not known",
            )
        ]
        assert found["probes"] == [
            ORDERS,
            CUSTOMERS,
            ["MAIN_RAW", "RAW_ORDERS"],
            ["MAIN_RAW", "RAW_CUSTOMERS"],
        ]

    def test_with_no_loader(self, shop):
        scan = read(shop, project(loaders=()))
        assert scan["pipelines"] == [] and scan["opaque"] == 1

    def test_one_a_job_runs_is_not(self, shop):
        assert "plugins" not in pipelines(read(shop, project(jobs=(DAILY,))))
