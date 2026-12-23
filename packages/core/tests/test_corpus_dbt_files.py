"""The manifest the corpus scorer writes from a dbt project's files (tasks 9.9 and 10.9):
corpus/dbt_files.py.

It stands in for the manifest ``dbt parse`` would write, for the readers that link to the dbt
graph, in repositories that commit none. So it is held to impact-shop's real manifest, and to
dbt's rules for configs, schemas and relation names, without rendering any Jinja.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from support import IMPACT_SHOP

CORPUS = Path(__file__).resolve().parents[3] / "corpus"
sys.path.insert(0, str(CORPUS))
import dbt_files  # noqa: E402

SHOP = {"adapter": "duckdb", "database": "impact_shop", "schema": "main"}


def test_it_writes_impact_shop_s_manifest_as_dbt_does():
    real = json.loads((IMPACT_SHOP / "target" / "manifest.json").read_text(encoding="utf-8"))
    written, notes = dbt_files.write_manifest(IMPACT_SHOP, SHOP)
    assert notes == []
    assert written["metadata"]["dbt_schema_version"].endswith("/v12.json")
    for group in ("nodes", "sources"):
        expected = {
            uid: node
            for uid, node in real[group].items()
            if node["resource_type"] in ("model", "seed", "snapshot", "source")
        }
        mine = {u for u, n in written[group].items() if n["resource_type"] != "test"}
        assert mine == set(expected)
        for uid, node in expected.items():
            mine = written[group][uid]
            assert mine["relation_name"] == node["relation_name"], uid
            assert mine.get("patch_path") == node.get("patch_path"), uid
            assert mine["meta"] == node["meta"], uid
            columns = {c: (v.get("data_type"), v.get("meta")) for c, v in node["columns"].items()}
            assert {c: (v["data_type"], v["meta"]) for c, v in mine["columns"].items()} == columns
            if group == "nodes":
                assert sorted(mine["depends_on"]["nodes"]) == sorted(
                    node["depends_on"].get("nodes", [])
                )
    said = ("name", "fqn", "original_file_path", "column_name", "attached_node", "tags")

    def tests(manifest: dict) -> list:
        return sorted(
            ([n[k] for k in said], n["test_metadata"]["name"], n["depends_on"]["nodes"])
            for n in manifest["nodes"].values()
            if n["resource_type"] == "test"
        )

    assert tests(written) == tests(real) and tests(real)
    assert written["selectors"] == real["selectors"] == {}


def project(tmp_path: Path, files: dict[str, str]) -> Path:
    for name, text in files.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return tmp_path


DBT_PROJECT = """name: shop
models:
  shop:
    marts:
      +schema: marts
      +meta:
        team: finance
    old:
      +enabled: false
"""


def test_configs_add_up_from_the_folders_the_yaml_and_the_file(tmp_path):
    root = project(
        tmp_path,
        {
            "dbt_project.yml": DBT_PROJECT,
            "models/marts/orders.sql": (
                "{{ config(materialized='table', tags=['daily'], alias='orders_v2', "
                "meta={'owner': 'ops'}) }}\nselect 1"
            ),
            "models/marts/orders.yml": (
                "models:\n  - name: orders\n    config:\n      tags: ['core']\n"
                "      meta:\n        owner: data\n    columns:\n      - name: id\n"
                "        data_type: int\n        config:\n          meta:\n"
                "            dimension:\n              type: number\n"
            ),
            "models/old/gone.sql": "select 1",
            "models/staging/stg.sql": "{{ config(materialized='ephemeral') }} select 1",
        },
    )
    written, _ = dbt_files.write_manifest(root, {**SHOP, "adapter": "postgres"})
    orders = written["nodes"]["model.shop.orders"]
    assert orders["config"]["materialized"] == "table"
    assert orders["tags"] == ["core", "daily"]
    # The file's meta wins over the YAML's, and both merge with the folder's
    assert orders["meta"] == {"team": "finance", "owner": "ops"}
    assert orders["relation_name"] == '"impact_shop"."main_marts"."orders_v2"'
    assert orders["columns"]["id"]["meta"] == {"dimension": {"type": "number"}}
    assert orders["columns"]["id"]["config"]["meta"] == orders["columns"]["id"]["meta"]
    assert "model.shop.gone" not in written["nodes"]
    assert written["nodes"]["model.shop.stg"]["relation_name"] is None


@pytest.mark.parametrize(
    ("rule", "schema"),
    [("default", "analytics_marts"), ("custom", "marts"), ("target", "analytics")],
)
def test_a_custom_schema_follows_the_project_s_rule(tmp_path, rule, schema):
    root = project(tmp_path, {"dbt_project.yml": DBT_PROJECT, "models/marts/orders.sql": "1"})
    entry = {"adapter": "snowflake", "database": "DB", "schema": "analytics", "schema_rule": rule}
    written, _ = dbt_files.write_manifest(root, entry)
    assert written["nodes"]["model.shop.orders"]["relation_name"] == f"DB.{schema}.orders"


def test_a_schema_rule_it_does_not_know_is_refused(tmp_path):
    root = project(tmp_path, {"dbt_project.yml": DBT_PROJECT})
    entry = {"adapter": "snowflake", "database": "DB", "schema": "s", "schema_rule": "prefix"}
    with pytest.raises(ValueError, match="prefix"):
        dbt_files.write_manifest(root, entry)


@pytest.mark.parametrize(
    ("adapter", "relation"),
    [
        ("bigquery", "`p`.`d_marts`.`orders`"),
        ("snowflake", "p.d_marts.orders"),
        ("postgres", '"p"."d_marts"."orders"'),
    ],
)
def test_a_relation_is_quoted_as_its_adapter_quotes_it(tmp_path, adapter, relation):
    root = project(tmp_path, {"dbt_project.yml": DBT_PROJECT, "models/marts/orders.sql": "1"})
    written, _ = dbt_files.write_manifest(
        root, {"adapter": adapter, "database": "p", "schema": "d"}
    )
    assert written["nodes"]["model.shop.orders"]["relation_name"] == relation


@pytest.mark.parametrize(
    ("adapter", "database", "schema", "relations"),
    [
        ("databricks", "catalog", "schema", ["`samples`.`tpch`.`nation`", "`gold`.`s_x`.`orders`"]),
        ("bigquery", "project", "dataset", ["`samples`.`tpch`.`nation`", "`gold`.`s_x`.`orders`"]),
        # Another adapter has no such names, so dbt reads them as any other key
        ("snowflake", "catalog", "dataset", ["DB.raw.nation", "DB.s.orders"]),
    ],
)
def test_an_adapter_s_own_names_for_database_and_schema_are_dbt_s(
    tmp_path, adapter, database, schema, relations
):
    root = project(
        tmp_path,
        {
            "dbt_project.yml": f"name: shop\nmodels:\n  shop:\n    +{database}: silver\n",
            "models/orders.sql": f"{{{{ config({database}='gold', {schema}='x') }}}} select 1",
            "models/sources.yml": (
                f"sources:\n  - name: raw\n    {database}: samples\n    {schema}: tpch\n"
                "    tables: [{name: nation}]\n"
            ),
        },
    )
    entry = {"adapter": adapter, "database": "DB", "schema": "s"}
    written, _ = dbt_files.write_manifest(root, entry)
    assert [
        written["sources"]["source.shop.raw.nation"]["relation_name"],
        written["nodes"]["model.shop.orders"]["relation_name"],
    ] == relations


def test_a_call_outside_jinja_is_no_call(tmp_path):
    root = project(
        tmp_path,
        {
            "dbt_project.yml": DBT_PROJECT,
            "models/orders.sql": (
                "-- no config(pre_hook=...) here, nor ref('old')\n"
                "{# config(enabled=false) #}\n"
                "{{ config(post_hook=\"grant select on {{ this }} to 'bi'\", tags='daily') }}\n"
                "select * from {{ ref('stg') }} {% if true %}join {{ ref('items') }}{% endif %}"
            ),
            "models/stg.sql": "select 1",
            "models/items.sql": "select 1",
            "models/old.sql": "select 1",
            "tests/no_orders.sql": "-- ref('old')\nselect 1 from {{ ref('orders') }}",
        },
    )
    written, notes = dbt_files.write_manifest(root, {"adapter": "postgres", "schema": "public"})
    orders = written["nodes"]["model.shop.orders"]
    assert "pre-hook" not in orders["config"] and "pre_hook" not in orders["config"]
    assert orders["tags"] == ["daily"]
    assert sorted(orders["depends_on"]["nodes"]) == ["model.shop.items", "model.shop.stg"]
    test = written["nodes"]["test.shop.no_orders"]
    assert test["depends_on"]["nodes"] == ["model.shop.orders"]
    assert notes == []


@pytest.mark.parametrize("end", ["\n", "\r\n"])
def test_a_tab_at_a_line_s_end_is_nothing_as_in_dbt(tmp_path, end):
    root = project(tmp_path, {"dbt_project.yml": DBT_PROJECT, "models/orders.sql": "select 1"})
    text = f"models:{end}  - name: orders\t{end}    description: Orders \t{end}"
    (root / "models/schema.yml").write_bytes(text.encode())
    written, notes = dbt_files.write_manifest(root, {"adapter": "postgres", "schema": "public"})
    assert written["nodes"]["model.shop.orders"]["description"] == "Orders"
    assert notes == []


def test_a_value_nobody_worked_out_is_left_out_of_meta(tmp_path):
    root = project(
        tmp_path,
        {
            "dbt_project.yml": DBT_PROJECT,
            "models/orders.sql": "select 1",
            "models/schema.yml": (
                "models:\n  - name: orders\n    meta: {owner: ops, uri: \"{{ var('uri') }}\"}\n"
                "    columns:\n      - name: id\n        meta: {uri: \"{{ var('uri') }}\"}\n"
            ),
        },
    )
    written, notes = dbt_files.write_manifest(root, {"adapter": "postgres", "schema": "public"})
    orders = written["nodes"]["model.shop.orders"]
    assert orders["meta"] == {"owner": "ops"}
    assert orders["columns"]["id"]["meta"] == {}
    json.dumps(written)
    assert notes == ["not literal, and not worked out: {{ var('uri') }}"]


def test_jinja_is_looked_up_never_rendered(tmp_path):
    root = project(
        tmp_path,
        {
            "dbt_project.yml": (
                "name: shop\nmodels:\n  shop:\n    gold:\n"
                "      +database: \"{{ 'GOLD_PRO' if target.name == 'pro' else 'GOLD_DEV' }}\"\n"
                "    raw:\n      +enabled: \"{{ env_var('LOAD') == 'yes' }}\"\n"
            ),
            "models/gold/sales.sql": "select 1",
            "models/raw/load.sql": "select 1",
            "models/other/a.sql": (
                "{{ config(schema=var('where'), enabled=true) }} select * from {{ ref('sales') }}"
            ),
            "models/sources.yml": (
                'sources:\n  - name: raw\n    database: "{{ target.database }}"\n'
                "    tables:\n      - name: events\n"
            ),
        },
    )
    entry = {
        "adapter": "snowflake",
        "database": "DB",
        "schema": "S",
        "target_name": "dev",
        "jinja": {"{{ 'GOLD_PRO' if target.name == 'pro' else 'GOLD_DEV' }}": "GOLD_DEV"},
    }
    written, notes = dbt_files.write_manifest(root, entry)
    assert written["nodes"]["model.shop.sales"]["relation_name"] == "GOLD_DEV.S.sales"
    # Not worked out: enabled keeps its default, the schema the target's, and a note says so
    assert "model.shop.load" in written["nodes"]
    assert written["nodes"]["model.shop.a"]["relation_name"] == "DB.S.a"
    assert written["nodes"]["model.shop.a"]["depends_on"]["nodes"] == ["model.shop.sales"]
    assert sorted(n.split(": ", 1)[1] for n in notes) == [
        "{{ env_var('LOAD') == 'yes' }}",
        "{{ var('where') }}",
    ]
    # The target's own fields are the entry's
    assert written["sources"]["source.shop.raw.events"]["relation_name"] == "DB.raw.events"


def test_a_project_with_no_entry_is_refused():
    with pytest.raises(SystemExit, match="no entry"):
        dbt_files.entry_for({}, "owner/name", ".")


TESTS = {
    "dbt_project.yml": (
        "name: shop\nmodels:\n  shop:\n    old:\n      +enabled: false\n"
        "data_tests:\n  shop:\n    slow:\n      +enabled: false\n"
    ),
    "models/orders.sql": "select * from {{ source('raw', 'orders') }}",
    "models/customers.sql": "select 1",
    "models/untested.sql": "select 1",
    "models/old/gone.sql": "select 1",
    "models/marts/schema.yml": """
sources:
  - name: raw
    tables:
      - name: orders
        columns:
          - name: id
            tests: [unique]
models:
  - name: orders
    data_tests:
      - dbt_utils.equal_rowcount:
          arguments:
            compare_model: ref('customers')
      - unique:
          name: one_row_per_order
          column_name: id
          config: {tags: [nightly], severity: warn}
      - not_null:
          column_name: id
          enabled: false
    columns:
      - name: customer_id
        tests:
          - relationships: {to: "ref('customers')", field: id}
          - test_name: accepted_values
            values: [1, 2]
  - name: gone
    columns:
      - name: id
        tests: [unique]
unit_tests:
  - name: totals_add_up
    model: customers
    given: []
    expect: {rows: []}
""",
    "tests/no_lost_orders.sql": "select * from {{ ref('orders') }} -- {# ref('customers') #}",
    "tests/slow/all_orders.sql": "select * from {{ ref('orders') }}",
    "tests/generic/positive.sql": "{% test positive(model) %} select * from {{ ref('orders') }} "
    "{% endtest %}",
    "snapshots/kept.yml": "snapshots:\n  - name: kept\n    relation: ref('orders')\n",
    "selectors.yml": "selectors:\n  - name: nightly\n    definition: {method: tag, value: x}\n",
}


def test_tests_are_written_with_what_they_depend_on(tmp_path):
    written, notes = dbt_files.write_manifest(project(tmp_path, TESTS), SHOP)
    assert notes == []
    tests = {n["name"]: n for n in written["nodes"].values() if n["resource_type"] == "test"}
    deps = {name: test["depends_on"]["nodes"] for name, test in tests.items()}
    orders, customers = "model.shop.orders", "model.shop.customers"
    assert deps == {
        "unique_source_raw_orders_id": ["source.shop.raw.orders"],
        "dbt_utils_equal_rowcount_orders": [customers, orders],
        "one_row_per_order": [orders],
        "relationships_orders_customer_id": [customers, orders],
        "accepted_values_orders_customer_id": [orders],
        "no_lost_orders": [orders],
    }
    assert tests["one_row_per_order"]["tags"] == ["nightly"]
    assert tests["one_row_per_order"]["config"]["severity"] == "warn"
    assert tests["unique_source_raw_orders_id"]["attached_node"] is None
    assert tests["relationships_orders_customer_id"]["attached_node"] == orders
    assert tests["relationships_orders_customer_id"]["fqn"][:2] == ["shop", "marts"]
    assert tests["dbt_utils_equal_rowcount_orders"]["test_metadata"]["namespace"] == "dbt_utils"
    assert tests["accepted_values_orders_customer_id"]["test_metadata"]["kwargs"] == {
        "values": [1, 2]
    }
    (unit,) = written["unit_tests"].values()
    assert (unit["resource_type"], unit["depends_on"]["nodes"]) == ("unit_test", [customers])


def test_a_snapshot_in_yaml_and_the_yaml_selectors_are_written(tmp_path):
    written, _ = dbt_files.write_manifest(project(tmp_path, TESTS), SHOP)
    kept = written["nodes"]["snapshot.shop.kept"]
    assert kept["depends_on"]["nodes"] == ["model.shop.orders"]
    assert kept["original_file_path"] == "snapshots/kept.yml"
    assert written["selectors"]["nightly"]["definition"] == {"method": "tag", "value": "x"}


def test_the_reader_finds_the_tested_nodes_in_it_and_it_is_indexed(tmp_path):
    from lineagepilot_core.readers.common.manifest import load_manifest

    root = project(tmp_path / "shop", TESTS)
    graph, manifest, _ = dbt_files.index(tmp_path, "shop", SHOP, tmp_path / "scratch")
    assert root.is_dir() and "model.shop.orders" in graph.nodes
    nodes = load_manifest(str(manifest)).nodes.values()
    tested = {parent for n in nodes if n.test_type for parent in n.depends_on}
    assert tested == {"model.shop.orders", "model.shop.customers", "source.shop.raw.orders"}


def test_a_package_of_the_same_repository_is_written_with_the_project(tmp_path):
    """As dbt writes it: under its own name, with its own configs and the project's for it last."""
    root = project(
        tmp_path / "repo",
        {
            "dbt_project.yml": "name: kit\nmodels:\n  kit:\n    +schema: kit\n    +tags: [own]\n",
            "packages.yml": "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
            "models/base.sql": "select * from {{ source('raw', 'orders') }}",
            "models/spare.sql": "{{ config(enabled=true) }} select 1",
            "models/kit.yml": (
                "sources:\n  - name: raw\n    tables: [{name: orders}]\n"
                "models:\n  - name: base\n    columns: [{name: id, tests: [unique]}]\n"
            ),
            "integration_tests/dbt_project.yml": (
                "name: try_kit\nmodels:\n  kit:\n    +materialized: table\n"
                "    spare: {+enabled: false}\n"
            ),
            # dbt_packages may hold it too, and it may name the project that installs it
            "integration_tests/packages.yml": "packages:\n  - local: ../\n  - local: ../../gone\n",
            "integration_tests/models/check.sql": (
                "select * from {{ ref('kit', 'base') }} join {{ ref('base') }} "
                "join {{ source('raw', 'orders') }}"
            ),
            "integration_tests/seeds/orders.csv": "id\n1\n",
            "integration_tests/tests/same.sql": "select * from {{ ref('base') }}",
        },
    )
    entry = {**SHOP, "adapter": "postgres"}
    written, notes = dbt_files.write_manifest(root / "integration_tests", entry, root)
    tests = {u for u, n in written["nodes"].items() if n["resource_type"] == "test"}
    assert set(written["nodes"]) - tests == {
        "model.kit.base",
        "model.try_kit.check",
        "seed.try_kit.orders",
    }
    base = written["nodes"]["model.kit.base"]
    assert (base["config"]["materialized"], base["tags"]) == ("table", ["own"])
    assert base["relation_name"] == '"impact_shop"."main_kit"."base"'
    assert base["original_file_path"] == "models/base.sql"
    assert written["nodes"]["model.try_kit.check"]["depends_on"]["nodes"] == [
        "model.kit.base",
        "source.kit.raw.orders",
    ]
    assert {u.rsplit(".", 1)[0] for u in tests} == {"test.kit.unique_base_id", "test.try_kit"}
    assert written["metadata"]["project_name"] == "try_kit"
    assert [n.split(":")[0] for n in notes] == [
        "packages.yml",
        "packages.yml installs a package whose models are not written",
    ]
    # The package alone is the repository's other project, without the one that tests it
    alone, _ = dbt_files.write_manifest(root, entry, root)
    models = {u for u, n in alone["nodes"].items() if n["resource_type"] == "model"}
    assert models == {"model.kit.base", "model.kit.spare"}


def test_targets_take_the_tool_s_other_corpora_too(tmp_path):
    """A fresh corpus keeps its repositories' targets beside its labels (LP-6vp4)."""
    tool = tmp_path / "databricks"
    (tool / "fresh" / "labels").mkdir(parents=True)
    (tool / "work" / "a_b").mkdir(parents=True)
    (tool / "targets.json").write_text(
        json.dumps({"about": "tool", "a/b": {".": {"schema": "first"}}}), encoding="utf-8"
    )
    (tool / "fresh" / "targets.json").write_text(
        json.dumps({"about": "fresh", "c/d": {".": {"schema": "c"}}, "a/b": {".": {}}}),
        encoding="utf-8",
    )
    # A fetched repository's own file of that name is not a corpus's
    (tool / "work" / "targets.json").write_text(json.dumps({"e/f": {}}), encoding="utf-8")
    found = dbt_files.targets(tool / "targets.json")
    assert found == {
        "about": "tool",
        "a/b": {".": {"schema": "first"}},
        "c/d": {".": {"schema": "c"}},
    }
    assert dbt_files.targets(tmp_path / "none" / "targets.json") == {}


def test_a_model_s_versions_are_written_as_dbt_parse_writes_them(tmp_path):
    """dbt 1.12.6's `dbt parse` of this project gave every value asserted here (LP-6vp4)."""
    shop = project(
        tmp_path,
        {
            "dbt_project.yml": "name: shop\nmodels:\n  shop:\n    marts:\n      +schema: marts\n",
            "models/stg_orders.sql": "select 1 as id",
            "models/marts/orders_v1.sql": "select id from {{ ref('stg_orders') }}",
            # The latest version may be defined in the model's own file
            "models/marts/orders.sql": "select id, 2 as total from {{ ref('stg_orders') }}",
            "models/marts/legacy_thing.sql": "select 3 as id",
            "models/marts/report.sql": "select id from {{ ref('orders') }}",
            "models/marts/report_old.sql": "select id from {{ ref('orders', v=1) }}",
            "models/marts/orders.yml": """models:
  - name: orders
    latest_version: 2
    config:
      materialized: table
    columns:
      - name: id
        data_tests: [not_null]
    versions:
      - v: 1
      - v: 2
        config:
          alias: orders_current
      - v: 3
        defined_in: legacy_thing
""",
        },
    )
    written, notes = dbt_files.write_manifest(shop, {"adapter": "duckdb", "schema": "main"})
    assert notes == []
    models = {u: n for u, n in written["nodes"].items() if n["resource_type"] == "model"}
    said = ("name", "fqn", "alias", "schema", "version", "latest_version", "original_file_path")
    assert {u: tuple(n.get(k) for k in said) for u, n in models.items()} == {
        "model.shop.orders.v1": (
            "orders",
            ["shop", "marts", "orders", "v1"],
            "orders_v1",
            "main_marts",
            1,
            2,
            "models/marts/orders_v1.sql",
        ),
        "model.shop.orders.v2": (
            "orders",
            ["shop", "marts", "orders", "v2"],
            "orders_current",
            "main_marts",
            2,
            2,
            "models/marts/orders.sql",
        ),
        "model.shop.orders.v3": (
            "orders",
            ["shop", "marts", "orders", "v3"],
            "orders_v3",
            "main_marts",
            3,
            2,
            "models/marts/legacy_thing.sql",
        ),
        "model.shop.report": (
            "report",
            ["shop", "marts", "report"],
            "report",
            "main_marts",
            None,
            None,
            "models/marts/report.sql",
        ),
        "model.shop.report_old": (
            "report_old",
            ["shop", "marts", "report_old"],
            "report_old",
            "main_marts",
            None,
            None,
            "models/marts/report_old.sql",
        ),
        "model.shop.stg_orders": (
            "stg_orders",
            ["shop", "stg_orders"],
            "stg_orders",
            "main",
            None,
            None,
            "models/stg_orders.sql",
        ),
    }
    assert {n["config"]["materialized"] for u, n in models.items() if ".orders." in u} == {"table"}
    assert models["model.shop.report"]["depends_on"]["nodes"] == ["model.shop.orders.v2"]
    assert models["model.shop.report_old"]["depends_on"]["nodes"] == ["model.shop.orders.v1"]
    tests = {
        n["name"]: n["depends_on"]["nodes"]
        for n in written["nodes"].values()
        if n["resource_type"] == "test"
    }
    assert tests == {
        "not_null_orders_v1_id": ["model.shop.orders.v1"],
        "not_null_orders_v2_id": ["model.shop.orders.v2"],
        "not_null_orders_v3_id": ["model.shop.orders.v3"],
    }


def test_a_version_with_no_file_is_left_out_with_a_note(tmp_path):
    shop = project(
        tmp_path,
        {
            "dbt_project.yml": "name: shop\n",
            "models/orders_v1.sql": "select 1 as id",
            "models/orders.yml": (
                "models:\n  - name: orders\n    versions:\n      - v: 1\n      - v: 2\n"
            ),
        },
    )
    written, notes = dbt_files.write_manifest(shop, {"adapter": "duckdb", "schema": "main"})
    assert set(written["nodes"]) == {"model.shop.orders.v1"}
    assert written["nodes"]["model.shop.orders.v1"]["latest_version"] == 2
    assert notes == ["model orders's version 2 has no file of its own, so it is not written"]


def test_the_labels_name_a_version_of_a_model_by_its_version():
    import bi

    from lineagepilot_core.graph.model import MetadataGraph, Node, NodeKind

    graph = MetadataGraph()
    graph.add_node(Node(id="model.shop.orders.v2", kind=NodeKind.MODEL, name="orders", version="2"))
    graph.add_node(Node(id="model.shop.items", kind=NodeKind.MODEL, name="items"))
    assert bi.dbt_name(graph, "model.shop.orders.v2") == "orders.v2"
    assert bi.dbt_name(graph, "model.shop.items") == "items"


def test_a_source_split_over_several_entries_is_written_whole(tmp_path):
    """dbt keys a source by its table, so one source's tables may be declared in several
    entries, in one file or more, each with its own schema; every table is written, and a
    table declared twice is written once, as first declared."""
    root = project(
        tmp_path,
        {
            "dbt_project.yml": "name: shop\n",
            "models/a.yml": (
                "sources:\n  - name: raw\n"
                "    tables: [{name: orders, tests: [{not_null: {column_name: id}}]}]\n"
                "  - name: raw\n    schema: other\n    tables: [{name: refunds}]\n"
            ),
            "models/b.yml": (
                "sources:\n  - name: raw\n    schema: late\n"
                "    tables: [{name: customers}, {name: orders}]\n"
            ),
        },
    )
    written, notes = dbt_files.write_manifest(root, SHOP)
    assert notes == []
    sources = written["sources"]
    assert {uid: (s["schema"], s["original_file_path"]) for uid, s in sources.items()} == {
        "source.shop.raw.orders": ("raw", "models/a.yml"),
        "source.shop.raw.refunds": ("other", "models/a.yml"),
        "source.shop.raw.customers": ("late", "models/b.yml"),
    }
    tests = [n for n in written["nodes"].values() if n["resource_type"] == "test"]
    assert [(t["original_file_path"], t["depends_on"]["nodes"]) for t in tests] == [
        ("models/a.yml", ["source.shop.raw.orders"])
    ]
