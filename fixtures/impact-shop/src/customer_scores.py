# Databricks notebook source
# Scores each customer from the marts dbt builds. LineagePilot reads the tables a Python notebook
# reads and writes, so the task that runs it is downstream of the mart.

scores = spark.read.table("impact_shop.main.customer_revenue").selectExpr(
    "customer_id", "revenue / 1000 AS score"
)
scores.write.mode("overwrite").saveAsTable("impact_shop.reporting.customer_scores")
