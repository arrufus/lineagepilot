"""A dbt graph on Snowflake that the Power BI fixture's Shop model reads (task 9.6)."""

from __future__ import annotations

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
ORDERS, CUSTOMERS, STG = (
    "model.shop.fct_orders",
    "model.shop.dim_customers",
    "model.shop.stg_orders",
)
FIXTURES = "tests/fixtures/powerbi"


def powerbi_graph() -> MetadataGraph:
    """fct_orders and dim_customers in SHOP_DB.MARTS, as the fixture's partitions name them, and
    stg_orders upstream of fct_orders."""
    graph = MetadataGraph()
    graph.adapter_type = "snowflake"
    nodes = (
        (
            ORDERS,
            "fct_orders",
            "SHOP_DB.MARTS.FCT_ORDERS",
            ("ORDER_ID", "CUSTOMER_ID", "ORDER_DATE", "AMOUNT", "STATUS"),
        ),
        (
            CUSTOMERS,
            "dim_customers",
            "SHOP_DB.MARTS.DIM_CUSTOMERS",
            ("CUSTOMER_ID", "CUSTOMER_NAME", "REGION", "IS_CURRENT"),
        ),
        (STG, "stg_orders", "SHOP_DB.STAGING.STG_ORDERS", ("AMOUNT",)),
    )
    for node_id, name, relation, columns in nodes:
        graph.add_node(
            Node(node_id, NodeKind.MODEL, name, package="shop", file_path=f"models/{name}.sql")
        )
        graph.add_node(Node(f"relation:{relation}", NodeKind.RELATION, relation))
        graph.add_edge(EdgeKind.MATERIALISES, node_id, f"relation:{relation}", DECLARED)
        for column in columns:
            graph.add_column(Column(f"{node_id}#{column}", node_id, column))
    graph.add_edge(EdgeKind.DEPENDS_ON, STG, ORDERS, DECLARED)
    graph.add_edge(EdgeKind.DERIVES, f"{STG}#AMOUNT", f"{ORDERS}#AMOUNT", INFERRED)
    return graph
