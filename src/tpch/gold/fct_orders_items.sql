-- Gold Layer: Orders Items Fact
-- CDC from silver line_items

CREATE OR REFRESH STREAMING TABLE ${gold_schema}.fct_orders_items;

CREATE FLOW fct_orders_items_cdc AS AUTO CDC INTO ${gold_schema}.fct_orders_items
FROM stream(${silver_schema}.line_items)
KEYS (order_key, order_line_number)
SEQUENCE BY load_ts
STORED AS SCD TYPE 1
