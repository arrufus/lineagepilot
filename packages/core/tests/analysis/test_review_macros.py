"""A changed macro is followed to the models that call it (LP-a04).

The fixtures' manifests were written by dbt with their ``macros`` emptied, to keep them small, and
their nodes' ``depends_on.macros`` kept. Each test puts back the macros it needs, as dbt writes
them, in a copy of impact-shop's manifest."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from support import copy_impact_shop

from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import Macro
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project
from lineagepilot_core.snapshot import from_dict, to_dict

S = "model.impact_shop"
CENTS = "macros/cents_to_dollars.sql"
MODIFIED = FileStatus.MODIFIED


def macro(name: str, path: str, calls=(), package: str = "impact_shop") -> dict:
    """A macro as the manifest has it."""
    return {
        "name": name,
        "resource_type": "macro",
        "package_name": package,
        "path": path.split("/", 1)[-1],
        "original_file_path": path,
        "unique_id": f"macro.{package}.{name}",
        "macro_sql": f"{{% macro {name}() %}}{{% endmacro %}}",
        "depends_on": {"macros": list(calls)},
        "description": "",
        "meta": {},
        "docs": {"show": True, "node_color": None},
        "patch_path": None,
        "arguments": [],
        "created_at": 1700000000.0,
        "supported_languages": None,
    }


def shop(tmp_path: Path, *macros: dict, calls: dict | None = None, config: dict | None = None):
    """impact-shop with these macros, nodes that call more (``calls``), and config changed."""
    root = copy_impact_shop(tmp_path / "impact_shop")
    path = root / "target" / "manifest.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    data["macros"] = {m["unique_id"]: m for m in macros}
    for node_id, more in (calls or {}).items():
        data["nodes"][node_id]["depends_on"]["macros"] += more
    for node_id, settings in (config or {}).items():
        data["nodes"][node_id]["config"].update(settings)
    path.write_text(json.dumps(data), encoding="utf-8")
    return root


CENTS_MACRO = macro("cents_to_dollars", CENTS)


def review(root, *files):
    graph = index_project(root).graph
    assert graph is not None
    return review_changes(graph, list(files), read_project(root))


def changed(path, status=MODIFIED, previous=None):
    return ChangedFile(path, status, previous)


def ids(entries):
    return [e["id"] for e in entries]


def unknowns_of(result, subject):
    return [u["reason"] for u in result["unknowns"] if u["subject"] == subject]


class TestAMacroAModelCalls:
    def test_the_model_is_changed_and_what_is_below_it_impacted(self, tmp_path):
        result = review(shop(tmp_path, CENTS_MACRO), changed(CENTS))
        [node] = result["changedNodes"]
        assert node["id"] == f"{S}.stg_orders" and node["status"] == "modified"
        assert node["files"] == [{"path": CENTS, "status": "modified", "role": "definition"}]
        assert node["columns"]["state"] == "not_compared"
        assert node["columns"]["reason"] == (
            f"it calls cents_to_dollars, and {CENTS} changed, which holds it or a macro it "
            "calls: its columns are not compared, and what is below it is listed at model level"
        )
        impacted = {n["id"]: n for n in result["impacted"]}
        assert f"{S}.orders" in impacted and f"{S}.revenue_tiers" in impacted
        assert impacted[f"{S}.orders"]["reach"] == "model"
        assert unknowns_of(result, CENTS) == []

    def test_through_a_macro_that_calls_it(self, tmp_path):
        money = macro(
            "format_money", "macros/money.sql", calls=["macro.impact_shop.cents_to_dollars"]
        )
        root = shop(
            tmp_path,
            CENTS_MACRO,
            money,
            calls={f"{S}.customer_revenue": ["macro.impact_shop.format_money"]},
        )
        result = review(root, changed(CENTS))
        nodes = {n["id"]: n for n in result["changedNodes"]}
        assert sorted(nodes) == [f"{S}.customer_revenue", f"{S}.stg_orders"]
        assert nodes[f"{S}.customer_revenue"]["columns"]["reason"].startswith(
            "it calls format_money,"
        )
        # A change to the macro that calls it reaches only what calls that one
        assert ids(review(root, changed("macros/money.sql"))["changedNodes"]) == [
            f"{S}.customer_revenue"
        ]

    def test_a_deleted_macro_file_leaves_the_model_modified(self, tmp_path):
        result = review(shop(tmp_path, CENTS_MACRO), changed(CENTS, FileStatus.DELETED))
        [node] = result["changedNodes"]
        assert node["status"] == "modified"
        assert node["files"][0]["status"] == "deleted"

    def test_a_renamed_one_is_found_where_it_was(self, tmp_path):
        moved = changed("macros/money/cents.sql", FileStatus.RENAMED, previous=CENTS)
        result = review(shop(tmp_path, CENTS_MACRO), moved)
        assert ids(result["changedNodes"]) == [f"{S}.stg_orders"]

    def test_a_macro_of_a_package(self, tmp_path):
        star = macro("star", "macros/sql/star.sql", package="dbt_utils")
        root = shop(tmp_path, star, calls={f"{S}.orders": ["macro.dbt_utils.star"]})
        result = review(root, changed("dbt_packages/dbt_utils/macros/sql/star.sql"))
        assert ids(result["changedNodes"]) == [f"{S}.orders"]
        # The same path in the project is not the package's
        assert ids(review(root, changed("macros/sql/star.sql"))["changedNodes"]) == []

    def test_its_own_file_changed_too_is_compared_as_before(self, tmp_path):
        root = shop(tmp_path, CENTS_MACRO)
        result = review(root, changed(CENTS), changed("models/staging/stg_orders.sql"))
        [node] = result["changedNodes"]
        assert node["columns"]["state"] != "not_compared"
        assert {f["path"] for f in node["files"]} == {CENTS, "models/staging/stg_orders.sql"}


class TestAMaterialization:
    LAZY = "macros/lazy.sql"

    def test_reaches_the_models_materialized_with_it(self, tmp_path):
        root = shop(
            tmp_path,
            macro("materialization_lazy_default", self.LAZY),
            config={f"{S}.order_counts": {"materialized": "lazy"}},
        )
        result = review(root, changed(self.LAZY))
        [node] = result["changedNodes"]
        assert node["id"] == f"{S}.order_counts"
        assert node["columns"]["reason"].startswith("it calls materialization_lazy_default,")

    def test_not_one_for_another_adapter(self, tmp_path):
        root = shop(
            tmp_path,
            macro("materialization_lazy_snowflake", self.LAZY),
            config={f"{S}.order_counts": {"materialized": "lazy"}},
        )
        result = review(root, changed(self.LAZY))
        assert result["changedNodes"] == []
        assert "no model, seed or snapshot calls" in unknowns_of(result, self.LAZY)[0]


class TestWhatCannotBeFollowed:
    @pytest.mark.parametrize(
        "name", ["generate_schema_name", "generate_alias_name", "default__generate_database_name"]
    )
    def test_a_macro_dbt_calls_itself(self, tmp_path, name):
        root = shop(tmp_path, macro(name, "macros/names.sql"))
        result = review(root, changed("macros/names.sql"))
        assert result["changedNodes"] == []
        assert unknowns_of(result, "macros/names.sql") == [
            f"dbt calls {name} itself, for every node it builds: which ones it changes is not known"
        ]

    def test_with_models_that_call_it_too_both_are_said(self, tmp_path):
        root = shop(
            tmp_path,
            macro("cents_to_dollars", CENTS),
            macro("generate_schema_name", CENTS, calls=["macro.impact_shop.cents_to_dollars"]),
        )
        result = review(root, changed(CENTS))
        assert ids(result["changedNodes"]) == [f"{S}.stg_orders"]
        assert unknowns_of(result, CENTS)[0].startswith("dbt calls generate_schema_name itself")

    def test_a_macro_no_node_calls(self, tmp_path):
        root = shop(tmp_path, CENTS_MACRO, macro("unused", "macros/unused.sql"))
        result = review(root, changed("macros/unused.sql"))
        assert result["changedNodes"] == []
        assert unknowns_of(result, "macros/unused.sql") == [
            "a macro that no model, seed or snapshot calls, as the manifest records it: a test, "
            "a hook or dbt run-operation may call it"
        ]

    def test_a_macro_file_the_manifest_has_not_seen(self, tmp_path):
        root = shop(tmp_path, CENTS_MACRO)
        result = review(root, changed("macros/brand_new.sql", FileStatus.UNTRACKED))
        assert unknowns_of(result, "macros/brand_new.sql") == [
            "a macro the manifest has no record of: run dbt parse or dbt compile, and the "
            "models that call it are followed"
        ]

    def test_a_manifest_with_no_macros_says_so_as_before(self, tmp_path):
        result = review(copy_impact_shop(tmp_path / "impact_shop"), changed(CENTS))
        assert result["changedNodes"] == []
        assert unknowns_of(result, CENTS) == [
            "a macro: it can change any model that calls it, and which ones is not known"
        ]


class TestTheGraph:
    def test_holds_the_macros_and_what_each_node_calls(self, tmp_path):
        money = macro(
            "format_money", "macros/money.sql", calls=["macro.impact_shop.cents_to_dollars"]
        )
        graph = index_project(shop(tmp_path, CENTS_MACRO, money)).graph
        assert graph.macros["macro.impact_shop.format_money"] == Macro(
            "format_money",
            "impact_shop",
            "macros/money.sql",
            ("macro.impact_shop.cents_to_dollars",),
        )
        assert graph.node_macros == {f"{S}.stg_orders": ("macro.impact_shop.cents_to_dollars",)}

    def test_a_snapshot_keeps_them(self, tmp_path):
        graph = index_project(shop(tmp_path, CENTS_MACRO)).graph
        again = from_dict(json.loads(json.dumps(to_dict(graph))))
        assert again.macros == graph.macros and again.node_macros == graph.node_macros
