-- Gold Layer: Part Supplier Cross Reference Dimension
-- CDC from silver parts_suppliers

CREATE OR REFRESH STREAMING TABLE ${gold_schema}.dim_part_supplier_xrf;

CREATE FLOW dim_part_supplier_xrf_cdc AS AUTO CDC INTO ${gold_schema}.dim_part_supplier_xrf
FROM stream(${silver_schema}.parts_suppliers)
KEYS (part_key, supplier_key)
SEQUENCE BY load_ts
STORED AS SCD TYPE 1
