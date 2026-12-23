"""Which dbt relation an OpenLineage dataset names (task 11.6, the mapping note's platform table):
a fixture for each platform's naming, each a run event OpenLineage's schema takes, whose output is
impact-shop's ``raw_orders`` as that platform names it. The host is never compared (D-w), and the
parts are matched by the dbt adapter's case (D-q)."""

from __future__ import annotations

import json
import shutil

import pytest
from openlineage_support import PLATFORMS, RAW_ORDERS, linked, make_shop, out

from lineagepilot_core.graph.model import Confidence, EdgeKind
from lineagepilot_core.readers.openlineage.naming import (
    FILE,
    FILE_SCHEMES,
    OTHER,
    TABLE,
    named,
    scheme,
)

# Each fixture: the platform its namespace is, and the relation's parts its name gives
FIXTURES = {
    "snowflake": ("Snowflake", ("IMPACT_SHOP", "MAIN_RAW", "RAW_ORDERS")),
    "snowflake_locator": ("Snowflake", ("IMPACT_SHOP", "MAIN_RAW", "RAW_ORDERS")),
    "bigquery": ("BigQuery", ("impact_shop", "main_raw", "raw_orders")),
    "databricks_unity_catalog": ("Databricks", ("impact_shop", "main_raw", "raw_orders")),
    "databricks_provider": ("Databricks", ("impact_shop", "main_raw", "raw_orders")),
    "postgres": ("Postgres", ("impact_shop", "main_raw", "raw_orders")),
    "redshift": ("Redshift", ("impact_shop", "main_raw", "raw_orders")),
    "trino": ("Trino", ("impact_shop", "main_raw", "raw_orders")),
    "athena": ("Athena", ("impact_shop", "main_raw", "raw_orders")),
    "sqlserver": ("SQL Server", ("impact_shop", "main_raw", "raw_orders")),
    "fabric": ("Fabric", ("impact_shop", "main_raw", "raw_orders")),
    # Hive's names have no catalog: <database>.<table>, dbt-spark's <schema>.<table>
    "hive": ("Hive", ("main_raw", "raw_orders")),
}


def output(platform: str) -> dict:
    event = json.loads((PLATFORMS / f"{platform}.openlineage.json").read_text(encoding="utf-8"))
    return event["outputs"][0]


def test_there_is_a_fixture_for_each_platform():
    assert sorted(p.name.split(".")[0] for p in PLATFORMS.glob("*.openlineage.json")) == sorted(
        FIXTURES
    )


@pytest.mark.parametrize("platform", sorted(FIXTURES))
def test_each_platform_names_its_table(platform):
    found = named(output(platform)["namespace"], output(platform)["name"])
    name, parts = FIXTURES[platform]
    assert (found.kind, found.platform, found.parts) == (TABLE, name, parts)
    assert found.partial is False


@pytest.mark.parametrize("platform", sorted(FIXTURES))
def test_each_platform_s_table_is_the_dbt_source_it_loads(platform, tmp_path):
    """In impact-shop, a DuckDB project: the platform's rule gives the parts, and the adapter's
    case matches them, whatever the platform. A name of all three parts keeps its run event's
    confidence; Hive's two are matched in part, so ``heuristic``."""
    shop = make_shop(tmp_path / "shop")
    shutil.copy(PLATFORMS / f"{platform}.openlineage.json", shop / f"{platform}.openlineage.json")
    graph, _ = linked(shop)
    task = f"openlineage:loads/load_{platform}.load_{platform}"
    edge = out(graph, task)[(EdgeKind.LOADS, RAW_ORDERS)]
    expected = Confidence.HEURISTIC if platform == "hive" else Confidence.OBSERVED
    assert edge.confidence is expected and edge.evidence[0].origin.value == "openlineage"


def test_the_host_is_never_compared(tmp_path):
    """D-w: two accounts, two hosts, the same relation."""
    for namespace in ("snowflake://org-one", "snowflake://ORG-TWO.eu-west-1", "snowflake://x"):
        assert named(namespace, "DB.S.T").parts == ("DB", "S", "T")
    assert named("postgres://a:1", "db.s.t") == named("postgres://b:2", "db.s.t")


@pytest.mark.parametrize("namespace", [f"{s}://bucket" for s in sorted(FILE_SCHEMES)] + ["file"])
def test_a_file_s_path_names_no_table(namespace):
    found = named(namespace, "main_raw/raw_orders")
    assert (found.kind, found.parts) == (FILE, ())


@pytest.mark.parametrize(
    "namespace",
    [
        # DuckDB's, which neither the spec's page nor the client names
        "duckdb",
        "duckdb:///warehouse.duckdb",
        "kafka://broker:9092",
        "mysql://db:3306",
        "arn:aws:glue:eu-west-1:123456789012",
        # A table's scheme with no host, and BigQuery's word with one
        "postgres",
        "bigquery://project",
        "",
    ],
)
def test_any_other_namespace_names_no_table(namespace):
    assert named(namespace, "impact_shop.main_raw.raw_orders").kind == OTHER


@pytest.mark.parametrize(
    "name, kind, parts, partial",
    [
        ("db.s.t", TABLE, ("db", "s", "t"), False),
        ("s.t", TABLE, ("s", "t"), True),
        ("t", TABLE, ("t",), True),
        # Not a name in the platform's form
        ("a.db.s.t", OTHER, (), False),
        ("db..t", OTHER, (), False),
        ("db.s.", OTHER, (), False),
        ("", OTHER, (), False),
    ],
)
def test_a_name_with_fewer_parts_is_a_partial_name(name, kind, parts, partial):
    found = named("trino://h:8080", name)
    assert (found.kind, found.parts, found.partial) == (kind, parts, partial)


def test_hive_s_names_have_two_parts():
    assert named("hive://m:9083", "s.t").partial is False
    assert named("hive://m:9083", "t").partial is True
    assert named("hive://m:9083", "db.s.t").kind == OTHER


def test_a_scheme_is_read_whatever_its_case():
    assert scheme("SNOWFLAKE://Org-Acct") == "snowflake" and scheme(" BigQuery ") == "bigquery"
    assert named("Snowflake://org-acct", "d.s.t").platform == "Snowflake"
    assert named("BIGQUERY", "p.d.t").platform == "BigQuery"
