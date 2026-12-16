"""A dbt graph with Lightdash meta, for the Lightdash reader's tests (task 9.5)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from lineagepilot_core.graph.model import (
    Column,
    Confidence,
    EdgeKind,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
)

DECLARED = Evidence(Origin.MANIFEST, Confidence.DECLARED)
INFERRED = Evidence(Origin.COMPILED_SQL, Confidence.INFERRED)
ORDERS, CUSTOMERS, STG = "model.shop.orders", "model.shop.customers", "model.shop.stg_orders"

ORDERS_META: dict[str, Any] = {
    "joins": [
        {"join": "customers", "alias": "buyer", "sql_on": "${orders.customer_id} = ${buyer.id}"}
    ],
    "metrics": {
        "avg_amount": {"type": "average", "sql": "${amount}"},
        "no_sql": {"type": "number"},
        "per_order": {"type": "number", "sql": "${total} / NULLIF(${order_count}, 0)"},
        "order_count": {"type": "count_distinct", "sql": "${id}", "filters": [{"status": "done"}]},
    },
    "additional_dimensions": {
        "amount_band": {"type": "string", "sql": "CASE WHEN ${amount} > 100 THEN 'big' END"}
    },
    "explores": {"orders_alone": {"joins": []}},
}
ORDERS_COLUMNS: dict[str, tuple[str | None, dict[str, Any]]] = {
    "id": ("integer", {}),
    "customer_id": ("integer", {}),
    "amount": ("numeric", {"metrics": {"total": {"type": "sum"}}}),
    "created_at": ("timestamp", {"dimension": {"time_intervals": ["DAY", "MONTH"]}}),
    "ordered_on": ("date", {}),
    "shipped_at": ("timestamp", {"dimension": {"time_intervals": "OFF"}}),
    "status": ("varchar", {"dimension": {"name": "order_status"}}),
    "cost": ("numeric", {"dimension": {"sql": "${TABLE}.cost * 100"}}),
    "notes": ("varchar", {"dimension": {"sql": "(SELECT 1)"}}),
    "region": (
        "varchar",
        {"additional_dimensions": {"region_upper": {"type": "string", "sql": "UPPER(${region})"}}},
    ),
}


def lightdash_graph() -> MetadataGraph:
    graph = MetadataGraph()
    nodes = (
        (ORDERS, "orders", "db.analytics.orders", ORDERS_META, ORDERS_COLUMNS),
        (
            CUSTOMERS,
            "customers",
            "db.analytics.customers",
            {},
            {"id": ("integer", {}), "name": ("varchar", {}), "region": ("varchar", {})},
        ),
        (STG, "stg_orders", "db.staging.stg_orders", {}, {"amount": ("numeric", {})}),
    )
    for node_id, name, relation, meta, columns in nodes:
        graph.add_node(
            Node(
                node_id,
                NodeKind.MODEL,
                name,
                package="shop",
                file_path=f"models/{name}.sql",
                patch_path=f"models/{name}.yml",
                meta=meta,
            )
        )
        graph.add_node(Node(f"relation:{relation}", NodeKind.RELATION, relation))
        graph.add_edge(EdgeKind.MATERIALISES, node_id, f"relation:{relation}", DECLARED)
        for column, (data_type, column_meta) in columns.items():
            graph.add_column(
                Column(
                    f"{node_id}#{column}", node_id, column, data_type=data_type, meta=column_meta
                )
            )
    graph.add_edge(EdgeKind.DEPENDS_ON, STG, ORDERS, DECLARED)
    graph.add_edge(EdgeKind.DERIVES, f"{STG}#amount", f"{ORDERS}#amount", INFERRED)
    return graph


def write_manifest(root: Path, graph: MetadataGraph) -> Path:
    """The manifest ``graph`` stands for, at the project's ``target/manifest.json``, as far as the
    reader's child process reads one: its adapter, and the SQL in its models' ``meta`` (LP-1l6)."""
    nodes = {
        node.id: {
            "resource_type": node.kind.value,
            "name": node.name,
            "config": {"meta": dict(node.meta)},
            "columns": {
                c.name: {"name": c.name, "meta": dict(c.meta)} for c in graph.columns_of(node.id)
            },
        }
        for node in graph.nodes.values()
        if node.kind in (NodeKind.MODEL, NodeKind.SEED)
    }
    metadata = {
        "dbt_schema_version": "https://schemas.getdbt.com/dbt/manifest/v12.json",
        "adapter_type": graph.adapter_type,
    }
    path = root / "target" / "manifest.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"metadata": metadata, "nodes": nodes}), encoding="utf-8")
    return path
