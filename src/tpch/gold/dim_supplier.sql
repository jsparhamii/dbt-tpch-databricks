-- Gold Layer: Supplier Dimension
-- CDC from silver suppliers

CREATE OR REFRESH STREAMING TABLE ${gold_schema}.dim_supplier;

CREATE FLOW dim_supplier_cdc AS AUTO CDC INTO ${gold_schema}.dim_supplier
FROM stream(${silver_schema}.suppliers)
KEYS (supplier_key)
SEQUENCE BY load_ts
STORED AS SCD TYPE 1
