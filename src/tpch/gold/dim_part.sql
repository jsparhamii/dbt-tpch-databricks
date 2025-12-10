-- Gold Layer: Part Dimension
-- CDC from silver parts

CREATE OR REFRESH STREAMING TABLE ${gold_schema}.dim_part;

CREATE FLOW dim_part_cdc AS AUTO CDC INTO ${gold_schema}.dim_part
FROM stream(${silver_schema}.parts)
KEYS (part_key)
SEQUENCE BY load_ts
STORED AS SCD TYPE 1
