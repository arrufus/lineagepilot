"""The five naming rules of D-ag, each as its loader's code at its pin names a stream's table:
singer-sdk's SQL sink, MeltanoLabs' target-snowflake, z3z1ma's target-bigquery, and PipelineWise's,
for transferwise's target-snowflake and MeltanoLabs' target-duckdb."""

from __future__ import annotations

import pytest

from lineagepilot_core.readers.meltano import naming
from lineagepilot_core.readers.meltano.naming import (
    BIGQUERY,
    PIPELINEWISE,
    SDK,
    SNOWFLAKE,
    NamingError,
    Table,
)


class TestConform:
    """singer-sdk's ``SQLSink.conform_name``."""

    @pytest.mark.parametrize(
        "name, conformed",
        [
            ("orders", "orders"),
            ("Raw Orders", "raw_orders"),
            ("public.orders", "public_orders"),
            ("raw-orders", "raw_orders"),
            ("orders (v2)!", "orders_v2"),
            ("  Orders  ", "orders"),
            ("0rders", "arders"),
            ("9lives", "jlives"),
        ],
    )
    def test_a_name(self, name, conformed):
        assert naming.conform(name) == conformed

    def test_a_name_with_nothing_left(self):
        with pytest.raises(NamingError):
            naming.conform("!!!")


class TestSdk:
    @pytest.mark.parametrize(
        "stream, settings, table",
        [
            ("orders", {}, Table("orders")),
            ("orders", {"default_target_schema": "Raw Data"}, Table("orders", "Raw Data")),
            # A database tap's name: the schema from its second-to-last part
            ("public-orders", {}, Table("orders", "public")),
            ("shop-Public-Orders", {}, Table("orders", "public")),
            ("a-b-c-orders", {}, Table("orders")),
            # default_target_schema before the name's, as it is
            ("public-orders", {"default_target_schema": "raw"}, Table("orders", "raw")),
            ("public-Order Lines", {}, Table("order_lines", "public")),
        ],
    )
    def test_a_stream(self, stream, settings, table):
        assert naming.table_for(SDK, stream, settings) == table


class TestSnowflake:
    @pytest.mark.parametrize(
        "stream, settings, table",
        [
            ("orders", {"schema": "raw"}, Table("ORDERS", "RAW")),
            ("orders", {"default_target_schema": "raw", "schema": "x"}, Table("ORDERS", "RAW")),
            ("public-orders", {"schema": "raw"}, Table("ORDERS", "PUBLIC")),
            ("orders", {"schema": "raw", "database": "shop"}, Table("ORDERS", "RAW", "SHOP")),
            ("orders", {}, Table("ORDERS")),
            # use_raw_stream_names: the whole name, conformed
            ("public-orders", {"use_raw_stream_names": True}, Table("PUBLIC_ORDERS", "PUBLIC")),
            ("public-orders", {"use_raw_stream_names": False}, Table("ORDERS", "PUBLIC")),
            ("Raw Orders", {"use_raw_stream_names": True, "schema": "s"}, Table("RAW_ORDERS", "S")),
        ],
    )
    def test_a_stream(self, stream, settings, table):
        assert naming.table_for(SNOWFLAKE, stream, settings) == table

    def test_its_parts_put_the_database_first(self):
        table = naming.table_for(SNOWFLAKE, "orders", {"schema": "raw", "database": "shop"})
        assert table.parts == ["SHOP", "RAW", "ORDERS"]
        assert naming.table_for(SNOWFLAKE, "orders", {"schema": "raw"}).parts == ["RAW", "ORDERS"]


class TestBigQuery:
    @pytest.mark.parametrize(
        "stream, table",
        [
            ("orders", "orders"),
            ("Raw-Orders", "raw_orders"),
            ("public.orders", "public_orders"),
            ("Raw Customers", "raw_customers"),
            # Not the SDK's: a digit stays, and nothing is removed
            ("9lives!", "9lives_"),
        ],
    )
    def test_a_stream(self, stream, table):
        assert naming.table_for(BIGQUERY, stream, {"dataset": "raw"}) == Table(table, "raw")

    def test_without_a_dataset(self):
        assert naming.table_for(BIGQUERY, "orders", {}) == Table("orders")


class TestPipelineWise:
    MAPPED = {
        "default_target_schema": " raw ",
        "schema_mapping": {"public": {"target_schema": "main_raw"}},
    }

    @pytest.mark.parametrize(
        "stream, settings, table",
        [
            ("orders", {"default_target_schema": "raw"}, Table("orders", "raw")),
            ("public-orders", {"default_target_schema": "raw"}, Table("orders", "raw")),
            ("Public-Orders.V2", {"default_target_schema": "raw"}, Table("orders_v2", "raw")),
            # Three parts or more: a catalog, a schema and the rest joined by _
            ("shop-public-order-lines", {"default_target_schema": "r"}, Table("order_lines", "r")),
            # schema_mapping by the name's schema, or else default_target_schema, trimmed
            ("public-orders", MAPPED, Table("orders", "main_raw")),
            ("sales-orders", MAPPED, Table("orders", "raw")),
            ("orders", MAPPED, Table("orders", "raw")),
        ],
    )
    def test_a_stream(self, stream, settings, table):
        assert naming.table_for(PIPELINEWISE, stream, settings) == table

    @pytest.mark.parametrize(
        "settings",
        [{}, {"default_target_schema": "  "}, {"schema_mapping": {"public": {}}}],
    )
    def test_no_schema_stops_the_loader(self, settings):
        with pytest.raises(NamingError, match="neither default_target_schema nor schema_mapping"):
            naming.table_for(PIPELINEWISE, "public-orders", settings)

    def test_split(self):
        assert naming.split_stream("orders") == (None, None, "orders")
        assert naming.split_stream("public-orders") == (None, "public", "orders")
        assert naming.split_stream("db-public-a-b") == ("db", "public", "a_b")


class TestEveryStream:
    """D-ab: the schema every stream of a wildcard goes to, whatever its name."""

    @pytest.mark.parametrize(
        "rule, settings, schema",
        [
            (SDK, {"default_target_schema": "raw"}, "raw"),
            (SDK, {}, None),
            (SNOWFLAKE, {"schema": "raw"}, "RAW"),
            (SNOWFLAKE, {"default_target_schema": "raw", "schema": "x"}, "RAW"),
            (BIGQUERY, {"dataset": "raw"}, "raw"),
            (BIGQUERY, {}, None),
            (PIPELINEWISE, {"default_target_schema": " raw "}, "raw"),
            # Mapped by each stream's schema: it depends on the name
            (PIPELINEWISE, TestPipelineWise.MAPPED, None),
        ],
    )
    def test_its_schema(self, rule, settings, schema):
        assert naming.schema_for_every_stream(rule, settings) == schema

    def test_its_database_is_snowflake_s_alone(self):
        assert naming.database_for_every_stream(SNOWFLAKE, {"database": "shop"}) == "SHOP"
        assert naming.database_for_every_stream(BIGQUERY, {"database": "shop"}) is None


@pytest.mark.parametrize(
    "rule, table",
    [(SDK, "orders"), (SNOWFLAKE, "ORDERS"), (BIGQUERY, "public_orders"), (PIPELINEWISE, "orders")],
)
def test_the_table_alone(rule, table):
    assert naming.table_name(rule, "public-Orders") == table


def test_each_loader_has_its_rule():
    assert naming.RULES == {
        ("target-snowflake", "meltanolabs"): SNOWFLAKE,
        ("target-bigquery", "z3z1ma"): BIGQUERY,
        ("target-snowflake", "transferwise"): PIPELINEWISE,
        ("target-duckdb", "meltanolabs"): PIPELINEWISE,
    }
    assert (
        set(naming.RULE_NAMES) == set(naming.SETTINGS) == {SDK, SNOWFLAKE, BIGQUERY, PIPELINEWISE}
    )
