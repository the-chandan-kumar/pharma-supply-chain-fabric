# Fabric notebook source
# nb_01_bronze_ingest
#
# Lands raw source files from Files/landing into bronze Delta tables.
# - Schema-on-read: every column is kept as a string, nothing is cleaned here.
# - Incremental: a control table (ctl_ingestion_log) records which files have
#   been loaded, so a re-run only picks up new files.
# - Lineage: every row carries _source_file, _ingested_at and _batch_id.

# CELL ********************
# PARAMETERS (toggled as a parameter cell in Fabric; overridden by the pipeline)

batch_id = "manual"
landing_path = "Files/landing"

# CELL ********************

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pharma_utils import list_files, table_exists, write_table, with_audit_columns

CONTROL_TABLE = "ctl_ingestion_log"

if not table_exists(spark, CONTROL_TABLE):
    empty = spark.createDataFrame([], "file_path string, target_table string, batch_row_count long, batch_id string, loaded_at timestamp")
    write_table(empty, CONTROL_TABLE)

already_loaded = {r.file_path for r in spark.table(CONTROL_TABLE).select("file_path").collect()}


def new_files(folder: str, suffix: str):
    files = [f for f in list_files(f"{landing_path}/{folder}", suffix) if f not in already_loaded]
    print(f"{folder}: {len(files)} new file(s)")
    return files


def log_load(files, table, rows):
    log = spark.createDataFrame(
        [(f, table, rows, batch_id) for f in files],
        "file_path string, target_table string, batch_row_count long, batch_id string",
    ).withColumn("loaded_at", F.current_timestamp())
    write_table(log, CONTROL_TABLE, mode="append")

# CELL ********************
# Master data (full refresh every run: small and slowly changing)

for name in ["products", "depots", "distributors"]:
    df = (spark.read.option("header", True).csv(f"{landing_path}/master/{name}.csv"))
    df = with_audit_columns(df, batch_id)
    write_table(df, f"bronze_{name}")
    print(f"bronze_{name}: {df.count()} rows")

# CELL ********************
# ERP sales orders: monthly CSV extracts dropped on SFTP by the ERP job

files = new_files("erp_sales_orders", ".csv")
if files:
    df = spark.read.option("header", True).option("inferSchema", False).csv(files)
    df = with_audit_columns(df, batch_id)
    write_table(df, "bronze_erp_sales_orders", mode="append" if table_exists(spark, "bronze_erp_sales_orders") else "overwrite")
    log_load(files, "bronze_erp_sales_orders", df.count())

# CELL ********************
# WMS inventory: weekly snapshots from the warehouse REST API (JSON Lines)

files = new_files("wms_inventory", ".jsonl")
if files:
    df = spark.read.json(files, primitivesAsString=True)
    df = with_audit_columns(df, batch_id)
    write_table(df, "bronze_wms_inventory", mode="append" if table_exists(spark, "bronze_wms_inventory") else "overwrite")
    log_load(files, "bronze_wms_inventory", df.count())

# CELL ********************
# Cold-chain shipments: one JSON document per month with a nested array.
# Bronze keeps one row per shipment with telemetry as raw JSON text.

files = new_files("coldchain_shipments", ".json")
if files:
    raw = spark.read.option("multiLine", True).json(files)
    df = (raw.select(F.col("_metadata.file_path").alias("_source_file"),
                     F.col("extractedAt").alias("extracted_at"),
                     F.explode("shipments").alias("s"))
             .select("_source_file", "extracted_at",
                     F.col("s.shipmentId").alias("shipment_id"),
                     F.col("s.orderId").alias("order_id"),
                     F.col("s.originDepot").alias("origin_depot"),
                     F.col("s.destinationDistributor").alias("destination_distributor"),
                     F.col("s.carrier").alias("carrier"),
                     F.col("s.dispatchTs").alias("dispatch_ts"),
                     F.col("s.deliveredTs").alias("delivered_ts"),
                     F.col("s.promisedDate").alias("promised_date"),
                     F.col("s.coldChain").cast("string").alias("cold_chain"),
                     F.to_json("s.telemetry").alias("telemetry_json"))
             .withColumn("_ingested_at", F.current_timestamp())
             .withColumn("_batch_id", F.lit(batch_id)))
    write_table(df, "bronze_coldchain_shipments", mode="append" if table_exists(spark, "bronze_coldchain_shipments") else "overwrite")
    log_load(files, "bronze_coldchain_shipments", df.count())

# CELL ********************

summary = {t: spark.table(t).count() for t in ["bronze_erp_sales_orders", "bronze_wms_inventory", "bronze_coldchain_shipments"]}
print(summary)
