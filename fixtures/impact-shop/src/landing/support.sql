USE SCHEMA support;

CREATE OR REFRESH MATERIALIZED VIEW best_customers AS
SELECT customer_id, revenue FROM main.customer_revenue WHERE revenue > 1000;
