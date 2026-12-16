-- What finance reads each morning
CREATE OR REPLACE TABLE reporting.daily_revenue AS
SELECT customer_id, revenue FROM impact_shop.main.customer_revenue;
