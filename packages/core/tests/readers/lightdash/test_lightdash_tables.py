"""Lightdash's tables, dimensions and metrics, from the dbt graph's meta (task 9.5)."""

from __future__ import annotations

from lightdash_graph import CUSTOMERS, ORDERS, lightdash_graph

from lineagepilot_core.graph.model import Node, NodeKind
from lineagepilot_core.readers.lightdash.tables import tables


def orders():
    return tables(lightdash_graph())["orders"]


class TestWhichModels:
    def test_every_model_is_a_table_and_meta_says_which_lightdash_reads(self):
        found = tables(lightdash_graph())
        assert sorted(found) == ["customers", "orders", "stg_orders"]
        assert found["orders"].lightdash and not found["customers"].lightdash
        assert found["orders"].node.id == ORDERS and found["customers"].node.id == CUSTOMERS

    def test_a_column_s_meta_is_enough(self):
        graph = lightdash_graph()
        graph.columns[f"{CUSTOMERS}#name"].meta = {"dimension": {"label": "Name"}}
        assert tables(graph)["customers"].lightdash

    def test_ephemeral_models_and_nodes_with_no_file_are_not_tables(self):
        graph = lightdash_graph()
        graph.add_node(
            Node(
                "model.shop.eph",
                NodeKind.MODEL,
                "eph",
                file_path="e.sql",
                materialization="ephemeral",
            )
        )
        graph.add_node(Node("model.shop.ext", NodeKind.MODEL, "ext"))
        graph.add_node(Node("seed.shop.codes", NodeKind.SEED, "codes", file_path="seeds/codes.csv"))
        assert set(tables(graph)) == {"customers", "orders", "stg_orders", "codes"}

    def test_two_packages_with_one_name_are_qualified(self):
        graph = lightdash_graph()
        graph.add_node(
            Node("model.other.orders", NodeKind.MODEL, "orders", package="other", file_path="o.sql")
        )
        found = tables(graph)
        assert {"shop__orders", "other__orders"} <= set(found) and "orders" not in found

    def test_the_latest_version_of_a_model(self):
        graph = lightdash_graph()
        for version in ("1", "2"):
            graph.add_node(
                Node(
                    f"model.shop.v.v{version}",
                    NodeKind.MODEL,
                    "v",
                    package="shop",
                    file_path="v.sql",
                    version=version,
                )
            )
        assert tables(graph)["v"].node.id == "model.shop.v.v2"


class TestDimensions:
    def test_a_column_is_a_dimension_by_its_key_and_its_name(self):
        table = orders()
        status = table.dimensions["status"]
        assert (status.key, status.name, status.sql, status.custom) == (
            "status",
            "order_status",
            "${TABLE}.status",
            False,
        )
        assert table.dimension("order_status") is status and table.dimension("status") is None

    def test_a_dimension_with_sql_of_its_own_is_custom(self):
        table = orders()
        assert (
            table.dimensions["cost"].custom
            and table.dimensions["cost"].sql == "${TABLE}.cost * 100"
        )
        assert not table.dimensions["id"].custom

    def test_intervals(self):
        table = orders()
        assert table.dimensions["created_at"].intervals == ("day", "month")
        assert table.dimensions["ordered_on"].intervals == (
            "day",
            "week",
            "month",
            "quarter",
            "year",
        )
        assert table.dimensions["shipped_at"].intervals == ()
        assert table.dimension("created_at_month") is table.dimensions["created_at"]
        assert table.dimension("created_at_week") is None
        assert table.dimension("ordered_on_quarter") is table.dimensions["ordered_on"]

    def test_a_timestamp_s_default_intervals_have_raw(self):
        graph = lightdash_graph()
        graph.columns[f"{CUSTOMERS}#name"].data_type = "timestamp with time zone"
        assert tables(graph)["customers"].dimensions["name"].intervals[0] == "raw"

    def test_additional_dimensions(self):
        table = orders()
        under = table.dimensions["region_upper"]
        assert (under.sql, under.custom) == ("UPPER(${region})", True)
        model = table.dimensions["amount_band"]
        assert model.custom and model.sql.startswith("CASE WHEN ${amount}")

    def test_a_column_s_additional_dimension_reads_its_own_name_by_default(self):
        graph = lightdash_graph()
        graph.columns[f"{CUSTOMERS}#name"].meta = {
            "additional_dimensions": {"short": {"type": "string"}}
        }
        assert tables(graph)["customers"].dimensions["short"].sql == "${TABLE}.short"

    def test_a_model_s_additional_dimension_needs_a_type_and_sql(self):
        graph = lightdash_graph()
        graph.nodes[CUSTOMERS].meta = {"additional_dimensions": {"bad": {"type": "string"}}}
        table = tables(graph)["customers"]
        assert "bad" not in table.dimensions
        assert table.problems == [("bad", "additional_dimensions", "it needs both a type and sql")]


class TestMetrics:
    def test_a_column_s_metric_reads_its_dimension_s_sql(self):
        total = orders().metrics["total"]
        assert (total.sql, total.type, total.column) == ("${TABLE}.amount", "sum", "amount")

    def test_a_model_s_metrics(self):
        table = orders()
        assert table.metrics["avg_amount"].sql == "${amount}"
        assert table.metrics["no_sql"].sql is None
        assert table.metrics["order_count"].filters == ["status"]

    def test_a_column_s_metric_wins_and_one_named_like_a_dimension_is_dropped(self):
        graph = lightdash_graph()
        graph.nodes[ORDERS].meta = {
            "metrics": {"total": {"type": "max", "sql": "x"}, "id": {"type": "count"}}
        }
        table = tables(graph)["orders"]
        assert table.metrics["total"].type == "sum" and "id" not in table.metrics


class TestJoinsAndExplores:
    def test_joins_and_their_aliases(self):
        [join] = orders().joins
        assert (join.model, join.alias) == ("customers", "buyer")
        assert join.sql_on == "${orders.customer_id} = ${buyer.id}"

    def test_an_explore_has_its_own_joins(self):
        assert orders().explores == {"orders_alone": []}
