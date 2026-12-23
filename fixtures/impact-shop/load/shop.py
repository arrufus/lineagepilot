"""The shop's loads with dlt: the raw tables its dbt sources read, then its dbt project.

Read as syntax, never imported or run, so dlt need not be installed (task 11.7)."""

import dlt


@dlt.resource(name="raw_orders", write_disposition="replace")
def orders():
    yield from []


@dlt.resource(write_disposition="replace")
def raw_customers():
    yield from []


@dlt.source
def shop():
    return orders, raw_customers


pipeline = dlt.pipeline(pipeline_name="shop", destination="duckdb", dataset_name="main_raw")

if __name__ == "__main__":
    pipeline.run(shop())
    dlt.dbt.package(pipeline, "..").run_all()
