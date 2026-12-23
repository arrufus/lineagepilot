"""Two tasks that fill the tables the dbt sources read, so each loads its source, upstream of it."""

from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import DAG, Asset, task

with DAG("ingest", start_date=datetime(2026, 1, 1), schedule="@daily") as dag:
    SQLExecuteQueryOperator(
        task_id="load_orders",
        conn_id="warehouse",
        sql="insert into main_raw.raw_orders select * from landing.shop_orders",
        owner="ingest-eng",
    )

    # Airflow 3: the asset in a task's outlets names the table it fills, here in the Postgres
    # provider's form. Nothing else in the task says what it writes (task 11.7)
    customers = Asset("postgres://warehouse:5432/impact_shop/main_raw/raw_customers")

    @task(outlets=[customers], owner="ingest-eng")
    def load_customers():
        """Copy the shop's customers from its API."""

    load_customers()
