-- Gold Layer: Minimum Cost Suppliers Report
-- Per TPC-H Spec: 2.4.2 Minimum Cost Supplier Query (Q2)

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.rpt_minimum_cost_suppliers
COMMENT "Gold layer minimum cost suppliers report - TPC-H Q2"
AS
WITH parts_suppliers_ranked AS (
    SELECT
        ps.part_key,
        ps.supplier_key,
        ps.supplier_availabe_quantity,
        ps.supplier_cost_amount,
        p.part_name,
        p.part_manufacturer_name,
        p.part_size,
        p.part_type_name,
        s.supplier_name,
        s.supplier_address,
        s.supplier_phone_number,
        s.supplier_account_balance,
        s.nation_key AS supplier_nation_key,
        n.nation_name AS supplier_nation_name,
        n.region_key AS supplier_region_key,
        r.region_name AS supplier_region_name,
        RANK() OVER(PARTITION BY n.region_key, ps.part_key ORDER BY ps.supplier_cost_amount) AS supplier_cost_rank,
        ROW_NUMBER() OVER(PARTITION BY n.region_key, ps.part_key, ps.supplier_cost_amount ORDER BY s.supplier_account_balance DESC) AS supplier_rank
    FROM ${silver_schema}.parts_suppliers ps
    JOIN ${silver_schema}.parts p ON ps.part_key = p.part_key
    JOIN ${silver_schema}.suppliers s ON ps.supplier_key = s.supplier_key
    JOIN ${silver_schema}.nations n ON s.nation_key = n.nation_key
    JOIN ${silver_schema}.regions r ON n.region_key = r.region_key
)
SELECT
    psr.supplier_account_balance,
    psr.supplier_name,
    psr.supplier_nation_key,
    psr.supplier_region_key,
    psr.supplier_nation_name,
    psr.supplier_region_name,
    psr.part_key,
    psr.part_manufacturer_name,
    psr.part_size,
    psr.part_type_name,
    psr.supplier_cost_amount,
    psr.supplier_address,
    psr.supplier_phone_number,
    psr.supplier_cost_rank,
    psr.supplier_rank,
    current_timestamp() AS pipeline_load_ts
FROM parts_suppliers_ranked psr
WHERE psr.supplier_cost_rank = 1 
  AND psr.supplier_rank <= 100
ORDER BY psr.supplier_name, psr.part_key
