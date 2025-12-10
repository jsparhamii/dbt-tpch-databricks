-- Gold Layer: Customer Dimension
-- CDC from silver customers

CREATE OR REFRESH STREAMING TABLE ${gold_schema}.dim_customer;

CREATE FLOW dim_customer_cdc AS AUTO CDC INTO ${gold_schema}.dim_customer
FROM stream(${silver_schema}.customers)
KEYS (customer_key)
SEQUENCE BY load_ts
STORED AS SCD TYPE 1

