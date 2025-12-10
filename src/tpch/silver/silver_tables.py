# Silver Layer: Auto CDC from Snapshot
# TPC-H source tables with primary keys

from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import DecimalType

# Get pipeline parameters
src_catalog = spark.conf.get("src_catalog")
src_schema = spark.conf.get("src_schema")
silver_schema = spark.conf.get("silver_schema")


# =============================================================================
# Customers
# =============================================================================
@dp.view(name="customer_source")
def customer_source():
    return spark.read.table(f"{src_catalog}.{src_schema}.customer").select(
        col("c_custkey").alias("customer_key"),
        col("c_name").alias("customer_name"),
        col("c_address").alias("customer_address"),
        col("c_nationkey").alias("nation_key"),
        col("c_phone").alias("customer_phone_number"),
        col("c_acctbal").cast(DecimalType(16, 4)).alias("customer_account_balance"),
        col("c_mktsegment").alias("customer_market_segment_name"),
        col("c_comment").alias("customer_comment"),
        current_timestamp().alias("load_ts")
    )

dp.create_streaming_table(name=f"{silver_schema}.customers")

dp.create_auto_cdc_from_snapshot_flow(
    target=f"{silver_schema}.customers",
    source="customer_source",
    keys=["customer_key"],
    stored_as_scd_type=1
)


# =============================================================================
# Nations
# =============================================================================
@dp.view(name="nation_source")
def nation_source():
    return spark.read.table(f"{src_catalog}.{src_schema}.nation").select(
        col("n_nationkey").alias("nation_key"),
        col("n_name").alias("nation_name"),
        col("n_regionkey").alias("region_key"),
        col("n_comment").alias("nation_comment"),
        current_timestamp().alias("load_ts")
    )

dp.create_streaming_table(name=f"{silver_schema}.nations")

dp.create_auto_cdc_from_snapshot_flow(
    target=f"{silver_schema}.nations",
    source="nation_source",
    keys=["nation_key"],
    stored_as_scd_type=1
)


# =============================================================================
# Regions
# =============================================================================
@dp.view(name="region_source")
def region_source():
    return spark.read.table(f"{src_catalog}.{src_schema}.region").select(
        col("r_regionkey").alias("region_key"),
        col("r_name").alias("region_name"),
        col("r_comment").alias("region_comment"),
        current_timestamp().alias("load_ts")
    )

dp.create_streaming_table(name=f"{silver_schema}.regions")

dp.create_auto_cdc_from_snapshot_flow(
    target=f"{silver_schema}.regions",
    source="region_source",
    keys=["region_key"],
    stored_as_scd_type=1
)


# =============================================================================
# Suppliers
# =============================================================================
@dp.view(name="supplier_source")
def supplier_source():
    return spark.read.table(f"{src_catalog}.{src_schema}.supplier").select(
        col("s_suppkey").alias("supplier_key"),
        col("s_name").alias("supplier_name"),
        col("s_address").alias("supplier_address"),
        col("s_nationkey").alias("nation_key"),
        col("s_phone").alias("supplier_phone_number"),
        col("s_acctbal").cast(DecimalType(16, 4)).alias("supplier_account_balance"),
        col("s_comment").alias("supplier_comment"),
        current_timestamp().alias("load_ts")
    )

dp.create_streaming_table(name=f"{silver_schema}.suppliers")

dp.create_auto_cdc_from_snapshot_flow(
    target=f"{silver_schema}.suppliers",
    source="supplier_source",
    keys=["supplier_key"],
    stored_as_scd_type=1
)


# =============================================================================
# Parts
# =============================================================================
@dp.view(name="part_source")
def part_source():
    return spark.read.table(f"{src_catalog}.{src_schema}.part").select(
        col("p_partkey").alias("part_key"),
        col("p_name").alias("part_name"),
        col("p_mfgr").alias("part_manufacturer_name"),
        col("p_brand").alias("part_brand_name"),
        col("p_type").alias("part_type_name"),
        col("p_size").alias("part_size"),
        col("p_container").alias("part_container_desc"),
        col("p_retailprice").alias("retail_price"),
        col("p_comment").alias("part_comment"),
        current_timestamp().alias("load_ts")
    )

dp.create_streaming_table(name=f"{silver_schema}.parts")

dp.create_auto_cdc_from_snapshot_flow(
    target=f"{silver_schema}.parts",
    source="part_source",
    keys=["part_key"],
    stored_as_scd_type=1
)


# =============================================================================
# Orders
# =============================================================================
@dp.view(name="orders_source")
def orders_source():
    return spark.read.table(f"{src_catalog}.{src_schema}.orders").select(
        col("o_orderkey").alias("order_key"),
        col("o_custkey").alias("customer_key"),
        col("o_orderstatus").alias("order_status_code"),
        col("o_totalprice").cast(DecimalType(16, 4)).alias("order_amount"),
        col("o_orderdate").alias("order_date"),
        col("o_orderpriority").alias("order_priority_code"),
        col("o_clerk").alias("order_clerk_name"),
        col("o_shippriority").alias("shipping_priority"),
        col("o_comment").alias("order_comment"),
        current_timestamp().alias("load_ts")
    )

dp.create_streaming_table(name=f"{silver_schema}.orders")

dp.create_auto_cdc_from_snapshot_flow(
    target=f"{silver_schema}.orders",
    source="orders_source",
    keys=["order_key"],
    stored_as_scd_type=1
)


# =============================================================================
# Line Items
# =============================================================================
@dp.view(name="lineitem_source")
def lineitem_source():
    return spark.read.table(f"{src_catalog}.{src_schema}.lineitem").select(
        col("l_orderkey").alias("order_key"),
        col("l_partkey").alias("part_key"),
        col("l_suppkey").alias("supplier_key"),
        col("l_linenumber").alias("order_line_number"),
        col("l_quantity").alias("quantity"),
        col("l_extendedprice").cast(DecimalType(16, 4)).alias("extended_price"),
        col("l_discount").cast(DecimalType(16, 4)).alias("discount_percentage"),
        col("l_tax").cast(DecimalType(16, 4)).alias("tax_rate"),
        col("l_returnflag").alias("return_status_code"),
        col("l_linestatus").alias("order_line_status_code"),
        col("l_shipdate").alias("ship_date"),
        col("l_commitdate").alias("commit_date"),
        col("l_receiptdate").alias("receipt_date"),
        col("l_shipinstruct").alias("ship_instructions_desc"),
        col("l_shipmode").alias("ship_mode_name"),
        col("l_comment").alias("order_line_comment"),
        current_timestamp().alias("load_ts")
    )

dp.create_streaming_table(name=f"{silver_schema}.line_items")

dp.create_auto_cdc_from_snapshot_flow(
    target=f"{silver_schema}.line_items",
    source="lineitem_source",
    keys=["order_key", "order_line_number"],
    stored_as_scd_type=1
)


# =============================================================================
# Parts Suppliers
# =============================================================================
@dp.view(name="partsupp_source")
def partsupp_source():
    return spark.read.table(f"{src_catalog}.{src_schema}.partsupp").select(
        col("ps_partkey").alias("part_key"),
        col("ps_suppkey").alias("supplier_key"),
        col("ps_availqty").alias("supplier_availabe_quantity"),
        col("ps_supplycost").cast(DecimalType(16, 4)).alias("supplier_cost_amount"),
        col("ps_comment").alias("part_supplier_comment"),
        current_timestamp().alias("load_ts")
    )

dp.create_streaming_table(name=f"{silver_schema}.parts_suppliers")

dp.create_auto_cdc_from_snapshot_flow(
    target=f"{silver_schema}.parts_suppliers",
    source="partsupp_source",
    keys=["part_key", "supplier_key"],
    stored_as_scd_type=1
)
