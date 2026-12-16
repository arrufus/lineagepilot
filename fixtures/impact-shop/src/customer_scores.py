# Databricks notebook source
# Scores each customer from the marts dbt builds. LineagePilot does not read a Python notebook, so
# the review says so, at the task that runs it.

scores = spark.read.table("impact_shop.main.customer_revenue").selectExpr(
    "customer_id", "revenue / 1000 AS score"
)
scores.write.mode("overwrite").saveAsTable("impact_shop.reporting.customer_scores")
