-- Gold Layer: Orders Fact
-- CDC from silver orders

CREATE OR REFRESH STREAMING TABLE ${gold_schema}.fct_orders;

CREATE FLOW fct_orders_cdc AS AUTO CDC INTO ${gold_schema}.fct_orders
FROM stream(${silver_schema}.orders)
KEYS (order_key)
SEQUENCE BY load_ts
STORED AS SCD TYPE 1
