# Fabric notebook source
# nb_02_silver_transform
#
# Cleans and conforms bronze data into typed silver Delta tables.
#   sales orders : dedupe, fix mixed date formats, normalise product codes,
#                  quarantine rows that fail validation, derive line values
#   shipments    : parse telemetry, compute cold-chain excursions and lead time
#   inventory    : type, dedupe, days-to-expiry and expiry buckets
# Silver tables are upserted with MERGE on their business keys, so the
# notebook is safe to re-run.

# CELL ********************
# PARAMETERS

batch_id = "manual"
excursion_high_c = 8.0   # 2-8 C cold-chain band
excursion_low_c = 2.0

# CELL ********************

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pharma_utils import upsert, write_table

# CELL ********************
# Master data

products = (spark.table("bronze_products")
    .select(F.upper(F.trim("product_code")).alias("product_code"),
            "brand_name", "generic_name", "strength", "dosage_form", "therapeutic_area",
            F.col("pack_size").cast("int").alias("pack_size"),
            F.col("mrp_inr").cast("decimal(12,2)").alias("mrp_inr"),
            F.col("ptr_inr").cast("decimal(12,2)").alias("ptr_inr"),
            F.col("pts_inr").cast("decimal(12,2)").alias("pts_inr"),
            F.col("unit_cost_inr").cast("decimal(12,2)").alias("unit_cost_inr"),
            (F.col("cold_chain_flag") == "Y").alias("is_cold_chain"),
            F.col("shelf_life_months").cast("int").alias("shelf_life_months")))
write_table(products, "silver_products")

depots = spark.table("bronze_depots").drop("_source_file", "_ingested_at", "_batch_id")
write_table(depots, "silver_depots")

distributors = (spark.table("bronze_distributors")
    .select("distributor_id", "distributor_name", "city", "state", "serving_depot", "tier",
            F.col("credit_days").cast("int").alias("credit_days"),
            F.to_date("onboarded_on").alias("onboarded_on")))
write_table(distributors, "silver_distributors")

# CELL ********************
# Sales orders

raw = spark.table("bronze_erp_sales_orders").where(F.col("_batch_id") == batch_id) \
    if batch_id != "full" else spark.table("bronze_erp_sales_orders")

orders = (raw
    .withColumn("product_code", F.upper(F.trim("product_code")))
    .withColumn("order_date", F.coalesce(
        F.to_date(F.expr("try_to_timestamp(order_date, 'yyyy-MM-dd')")),
        F.to_date(F.expr("try_to_timestamp(order_date, 'dd-MM-yyyy')"))))
    .withColumn("promised_delivery_date", F.to_date("promised_delivery_date"))
    .withColumn("order_line", F.col("order_line").cast("int"))
    .withColumn("ordered_qty", F.col("ordered_qty").cast("int"))
    .withColumn("invoiced_qty", F.col("invoiced_qty").cast("int"))
    .withColumn("unit_price_inr", F.col("unit_price_inr").cast("decimal(12,2)"))
    .withColumn("discount_pct", F.col("discount_pct").cast("decimal(5,2)")))

# exact re-sends of the same line: keep the latest ingested copy
w = Window.partitionBy("order_id", "order_line").orderBy(F.col("_ingested_at").desc())
orders = orders.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")

valid_products = spark.table("silver_products").select("product_code")
orders = (orders
    .join(valid_products.withColumn("_known_product", F.lit(True)), "product_code", "left")
    .withColumn("reject_reason",
        F.when(F.col("distributor_id").isNull(), "MISSING_DISTRIBUTOR")
         .when(F.col("_known_product").isNull(), "UNKNOWN_PRODUCT")
         .when(F.col("order_date").isNull(), "UNPARSEABLE_DATE")
         .when(F.col("ordered_qty").isNull() | F.col("unit_price_inr").isNull(), "INVALID_NUMERIC"))
    .drop("_known_product"))

rejects = orders.where(F.col("reject_reason").isNotNull()) \
    .select("order_id", "order_line", "order_date", "distributor_id", "product_code", "reject_reason", "_source_file", "_batch_id")
upsert(spark, rejects, "silver_rejected_order_lines", ["order_id", "order_line"])

clean = (orders.where(F.col("reject_reason").isNull()).drop("reject_reason")
    .withColumn("is_return", F.col("line_status") == "RETURNED")
    .withColumn("gross_value_inr", (F.col("invoiced_qty") * F.col("unit_price_inr")).cast("decimal(14,2)"))
    .withColumn("net_value_inr", (F.col("gross_value_inr") * (1 - F.col("discount_pct") / 100)).cast("decimal(14,2)"))
    .select("order_id", "order_line", "order_date", "distributor_id", "depot_code", "product_code",
            "ordered_qty", "invoiced_qty", "unit_price_inr", "discount_pct", "gross_value_inr", "net_value_inr",
            "line_status", "is_return", "promised_delivery_date", "_source_file", "_batch_id"))
upsert(spark, clean, "silver_sales_order_lines", ["order_id", "order_line"])
print(f"orders: {clean.count()} clean, {rejects.count()} rejected")

# CELL ********************
# Cold-chain shipments

telemetry_schema = T.StructType([
    T.StructField("loggerId", T.StringType()),
    T.StructField("intervalMinutes", T.IntegerType()),
    T.StructField("tempC", T.ArrayType(T.DoubleType())),
])

raw = spark.table("bronze_coldchain_shipments")
if batch_id != "full":
    raw = raw.where(F.col("_batch_id") == batch_id)

ship = (raw
    .dropDuplicates(["shipment_id"])
    .withColumn("t", F.from_json("telemetry_json", telemetry_schema))
    .withColumn("dispatch_ts", F.to_timestamp("dispatch_ts"))
    .withColumn("delivered_ts", F.to_timestamp("delivered_ts"))
    .withColumn("promised_date", F.to_date("promised_date"))
    .withColumn("is_cold_chain", F.col("cold_chain") == "true")
    .withColumn("excursion_readings", F.size(F.filter("t.tempC", lambda x: (x > excursion_high_c) | (x < excursion_low_c))))
    .withColumn("excursion_readings", F.when(F.col("is_cold_chain"), F.col("excursion_readings")).otherwise(F.lit(0)))
    .select("shipment_id", "order_id", "origin_depot", "destination_distributor", "carrier",
            "dispatch_ts", "delivered_ts", "promised_date", "is_cold_chain",
            F.col("t.loggerId").alias("logger_id"),
            F.array_min("t.tempC").alias("min_temp_c"),
            F.array_max("t.tempC").alias("max_temp_c"),
            "excursion_readings",
            (F.col("excursion_readings") * F.coalesce(F.col("t.intervalMinutes"), F.lit(30))).alias("excursion_minutes"),
            (F.col("excursion_readings") > 0).alias("has_excursion"),
            F.round((F.unix_timestamp("delivered_ts") - F.unix_timestamp("dispatch_ts")) / 3600, 1).alias("transit_hours"),
            (F.to_date("delivered_ts") <= F.col("promised_date")).alias("is_on_time"))
)
upsert(spark, ship, "silver_shipments", ["shipment_id"])
print(f"shipments: {ship.count()}")

# CELL ********************
# Inventory snapshots

raw = spark.table("bronze_wms_inventory")
if batch_id != "full":
    raw = raw.where(F.col("_batch_id") == batch_id)

inv = (raw
    .select(F.to_date("snapshotDate").alias("snapshot_date"),
            F.col("depot").alias("depot_code"),
            F.upper(F.trim("sku")).alias("product_code"),
            F.col("batchNo").alias("batch_no"),
            F.to_date("mfgDate").alias("mfg_date"),
            F.to_date("expiryDate").alias("expiry_date"),
            F.col("qtyOnHand").cast("int").alias("qty_on_hand"),
            F.col("stockStatus").alias("stock_status"))
    .dropDuplicates(["snapshot_date", "depot_code", "product_code", "batch_no"])
    .withColumn("days_to_expiry", F.datediff("expiry_date", "snapshot_date"))
    .withColumn("expiry_bucket",
        F.when(F.col("days_to_expiry") <= 0, "Expired")
         .when(F.col("days_to_expiry") <= 90, "0-90 days")
         .when(F.col("days_to_expiry") <= 180, "91-180 days")
         .otherwise("> 180 days")))
upsert(spark, inv, "silver_inventory_snapshots", ["snapshot_date", "depot_code", "product_code", "batch_no"])
print(f"inventory rows: {inv.count()}")
