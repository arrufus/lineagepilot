"""What the support desk sees of the orders, in Python beside the SQL of the other datasets."""

from pyspark import pipelines as dp

SCHEMA = spark.conf.get("marts_schema")


@dp.temporary_view(comment="The orders that are not finished")
def open_orders():
    return spark.read.table(f"{SCHEMA}.orders").where("status <> 'completed'")


@dp.materialized_view(name="support.open_orders_by_customer")
@dp.expect_or_drop("has_a_customer", "customer_id IS NOT NULL")
def open_orders_by_customer():
    return spark.read.table("open_orders").groupBy("customer_id").count()
