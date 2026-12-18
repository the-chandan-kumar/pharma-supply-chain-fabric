# Fabric notebook source
# nb_04_data_quality
#
# Runs data-quality checks on silver and gold, appends the results to
# dq_check_results, and returns a JSON status to the pipeline.
# The pipeline's If Condition only refreshes the semantic model when
# no CRITICAL check failed.

# CELL ********************
# PARAMETERS

batch_id = "manual"
max_reject_pct = 1.0          # % of order lines allowed in quarantine
max_inventory_age_days = 8    # inventory snapshot freshness

# CELL ********************

import json
from datetime import datetime
from pyspark.sql import functions as F
from pharma_utils import write_table

results = []

def check(name, table, severity, passed, observed):
    results.append((batch_id, name, table, severity, "PASS" if passed else "FAIL", str(observed), datetime.utcnow()))
    print(f"[{'PASS' if passed else 'FAIL'}] {severity:8} {table:28} {name}: {observed}")

# CELL ********************
# Primary keys are unique

for table, keys in {
    "fact_sales_line": ["order_id", "order_line"],
    "fact_shipment": ["shipment_id"],
    "fact_inventory_batch": ["snapshot_date_key", "depot_code", "product_code", "batch_no"],
    "dim_product": ["product_code"],
    "dim_distributor": ["distributor_id"],
}.items():
    dupes = spark.table(table).groupBy(*keys).count().where("count > 1").count()
    check("unique_key", table, "CRITICAL", dupes == 0, f"{dupes} duplicate keys")

# CELL ********************
# Referential integrity: every fact key exists in its dimension

for fact, col, dim, dim_col in [
    ("fact_sales_line", "product_code", "dim_product", "product_code"),
    ("fact_sales_line", "distributor_id", "dim_distributor", "distributor_id"),
    ("fact_sales_line", "order_date_key", "dim_date", "date_key"),
    ("fact_shipment", "depot_code", "dim_depot", "depot_code"),
    ("fact_inventory_batch", "product_code", "dim_product", "product_code"),
]:
    orphans = spark.table(fact).join(spark.table(dim).select(F.col(dim_col).alias(col)), col, "left_anti").count()
    check(f"fk_{col}", fact, "CRITICAL", orphans == 0, f"{orphans} orphan rows")

# CELL ********************
# Business rules and thresholds

total = spark.table("silver_sales_order_lines").count()
rejected = spark.table("silver_rejected_order_lines").count()
pct = round(rejected / (total + rejected) * 100, 2)
check("reject_rate", "silver_rejected_order_lines", "WARNING", pct <= max_reject_pct, f"{rejected} rows ({pct}%)")

neg = spark.table("fact_sales_line").where("invoiced_qty < 0 AND NOT is_return").count()
check("no_negative_qty_on_sales", "fact_sales_line", "CRITICAL", neg == 0, f"{neg} rows")

over = spark.table("fact_sales_line").where("invoiced_qty > ordered_qty AND NOT is_return").count()
check("invoiced_not_above_ordered", "fact_sales_line", "WARNING", over == 0, f"{over} rows")

bad_temp = spark.table("fact_shipment").where("is_cold_chain AND (max_temp_c IS NULL OR max_temp_c > 40)").count()
check("telemetry_present_and_plausible", "fact_shipment", "WARNING", bad_temp == 0, f"{bad_temp} shipments")

latest = spark.table("silver_inventory_snapshots").agg(F.max("snapshot_date")).first()[0]
latest_order = spark.table("silver_sales_order_lines").agg(F.max("order_date")).first()[0]
age = (latest_order - latest).days
check("inventory_freshness", "silver_inventory_snapshots", "WARNING", age <= max_inventory_age_days, f"latest snapshot {latest}, {age} days behind orders")

# CELL ********************

df = spark.createDataFrame(results, "batch_id string, check_name string, table_name string, severity string, status string, observed string, checked_at timestamp")
write_table(df, "dq_check_results", mode="append")

critical_failures = [r for r in results if r[3] == "CRITICAL" and r[4] == "FAIL"]
status = {"status": "FAILED" if critical_failures else "PASSED",
          "checks": len(results),
          "failed": sum(r[4] == "FAIL" for r in results),
          "critical_failed": len(critical_failures)}
print(status)

try:
    from notebookutils import mssparkutils
    mssparkutils.notebook.exit(json.dumps(status))   # read by the pipeline as @activity('DQ checks').output.result.exitValue
except ImportError:
    pass
