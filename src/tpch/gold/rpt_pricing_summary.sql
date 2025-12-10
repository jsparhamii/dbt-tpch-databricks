-- Gold Layer: Pricing Summary Report
-- Per TPC-H Spec: 2.4.1 Pricing Summary Report Query (Q1)

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.rpt_pricing_summary
COMMENT "Gold layer pricing summary report - TPC-H Q1"
AS
SELECT
    f.return_status_code,
    f.order_line_status_code,
    SUM(f.quantity) AS quantity,
    SUM(f.extended_price) AS gross_item_sales_amount,
    SUM(f.extended_price * (1 - f.discount_percentage)) AS discounted_item_sales_amount,
    SUM(f.extended_price * (1 - f.discount_percentage) * (1 + f.tax_rate)) AS net_item_sales_amount,

    AVG(f.quantity) AS avg_quantity,
    AVG(f.extended_price / NULLIF(f.quantity, 0)) AS avg_base_price,
    AVG(f.discount_percentage) AS avg_discount_percentage,

    COUNT(*) AS order_item_count,
    current_timestamp() AS pipeline_load_ts
FROM ${gold_schema}.fct_orders_items f
WHERE f.ship_date <= DATE_ADD(DATE('1998-12-01'), -90)
GROUP BY 
    f.return_status_code,
    f.order_line_status_code
