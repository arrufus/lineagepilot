"""A SQL task that fills the table a dbt source reads: it loads the source, upstream of it."""

from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG("ingest", start_date=datetime(2026, 1, 1), schedule="@daily") as dag:
    SQLExecuteQueryOperator(
        task_id="load_orders",
        conn_id="warehouse",
        sql="insert into main_raw.raw_orders select * from landing.shop_orders",
        owner="ingest-eng",
    )
