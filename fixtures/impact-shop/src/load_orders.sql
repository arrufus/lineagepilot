-- The day's orders, from the landing zone into the table dbt reads as the shop's orders source
INSERT INTO impact_shop.main_raw.raw_orders
SELECT * FROM landing.shop_orders WHERE loaded_on = current_date();
