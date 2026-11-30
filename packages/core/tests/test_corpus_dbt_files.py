"""The manifest the corpus scorer writes from a dbt project's files (task 9.9):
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
        assert set(written[group]) == set(expected)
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


@pytest.mark.parametrize(("rule", "schema"), [("default", "analytics_marts"), ("custom", "marts")])
def test_a_custom_schema_follows_the_project_s_rule(tmp_path, rule, schema):
    root = project(tmp_path, {"dbt_project.yml": DBT_PROJECT, "models/marts/orders.sql": "1"})
    entry = {"adapter": "snowflake", "database": "DB", "schema": "analytics", "schema_rule": rule}
    written, _ = dbt_files.write_manifest(root, entry)
    assert written["nodes"]["model.shop.orders"]["relation_name"] == f"DB.{schema}.orders"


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
