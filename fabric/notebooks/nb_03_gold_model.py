# Fabric notebook source
# nb_03_gold_model
#
# Builds the star schema that the Power BI semantic model reads in Direct Lake
# mode, plus one alert table that Power Automate polls.
#
#   dim_date, dim_product, dim_distributor, dim_depot
#   fact_sales_line        grain: order line
#   fact_shipment          grain: shipment (one per order), with OTIF flags
#   fact_inventory_batch   grain: weekly snapshot x depot x product x batch
#   gold_daily_alerts      grain: day x depot (feeds the Power Automate flow)

# CELL ********************
# PARAMETERS

near_expiry_days = 90
otif_alert_pct = 70     # rolling 7-day OTIF below this raises an alert

# CELL ********************

from pyspark.sql import Window
from pyspark.sql import functions as F
from pharma_utils import write_table

def date_key(col):
    return F.date_format(col, "yyyyMMdd").cast("int")

# CELL ********************
# dim_date: Indian financial year (April - March)

bounds = spark.table("silver_sales_order_lines").agg(F.min("order_date").alias("lo"), F.max("order_date").alias("hi")).first()
dim_date = (spark.sql(f"SELECT explode(sequence(to_date('{bounds.lo}'), to_date('{bounds.hi}'), interval 1 day)) AS date")
    .withColumn("date_key", date_key("date"))
    .withColumn("year", F.year("date"))
    .withColumn("month_no", F.month("date"))
    .withColumn("month_name", F.date_format("date", "MMM"))
    .withColumn("fy_start_year", F.when(F.month("date") >= 4, F.year("date")).otherwise(F.year("date") - 1))
    .withColumn("fiscal_year", F.concat(F.lit("FY"), (F.col("fy_start_year") % 100).cast("string"), F.lit("-"), ((F.col("fy_start_year") + 1) % 100).cast("string")))
    .withColumn("fiscal_month_no", ((F.month("date") + 8) % 12) + 1)
    .withColumn("fiscal_quarter", F.concat(F.lit("Q"), F.ceil(F.col("fiscal_month_no") / 3).cast("string")))
    .withColumn("week_start", F.date_sub(F.next_day("date", "Mon"), 7))
    .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
    .drop("fy_start_year"))
write_table(dim_date, "dim_date")

# CELL ********************
# Dimensions

write_table(spark.table("silver_products"), "dim_product")
write_table(spark.table("silver_depots"), "dim_depot")

dim_distributor = (spark.table("silver_distributors").alias("d")
    .join(spark.table("silver_depots").select(F.col("depot_code").alias("serving_depot"), "region"), "serving_depot", "left"))
write_table(dim_distributor, "dim_distributor")

# CELL ********************
# fact_sales_line

products = spark.table("silver_products").select("product_code", "unit_cost_inr")
fact_sales = (spark.table("silver_sales_order_lines")
    .join(products, "product_code", "left")
    .withColumn("order_date_key", date_key("order_date"))
    .withColumn("cogs_inr", (F.col("invoiced_qty") * F.col("unit_cost_inr")).cast("decimal(14,2)"))
    .withColumn("gross_margin_inr", (F.col("net_value_inr") - F.col("cogs_inr")).cast("decimal(14,2)"))
    .withColumn("is_line_in_full", (F.col("invoiced_qty") >= F.col("ordered_qty")) | F.col("is_return"))
    .select("order_id", "order_line", "order_date_key", "distributor_id", "depot_code", "product_code",
            "ordered_qty", "invoiced_qty", "unit_price_inr", "discount_pct",
            "gross_value_inr", "net_value_inr", "cogs_inr", "gross_margin_inr",
            "line_status", "is_return", "is_line_in_full"))
write_table(fact_sales, "fact_sales_line")

# CELL ********************
# fact_shipment with OTIF (On Time In Full)

in_full = (fact_sales.where(~F.col("is_return"))
    .groupBy("order_id")
    .agg(F.min(F.col("is_line_in_full").cast("int")).cast("boolean").alias("is_in_full"),
         F.sum("ordered_qty").alias("ordered_qty"),
         F.sum("invoiced_qty").alias("invoiced_qty")))

fact_shipment = (spark.table("silver_shipments")
    .join(in_full, "order_id", "left")
    .withColumn("dispatch_date_key", date_key("dispatch_ts"))
    .withColumn("is_otif", F.col("is_on_time") & F.coalesce(F.col("is_in_full"), F.lit(False)))
    .select("shipment_id", "order_id", "dispatch_date_key",
            F.col("origin_depot").alias("depot_code"),
            F.col("destination_distributor").alias("distributor_id"),
            "carrier", "dispatch_ts", "delivered_ts", "transit_hours",
            "ordered_qty", "invoiced_qty", "is_on_time", "is_in_full", "is_otif",
            "is_cold_chain", "has_excursion", "excursion_minutes", "min_temp_c", "max_temp_c"))
write_table(fact_shipment, "fact_shipment")

# CELL ********************
# fact_inventory_batch

fact_inv = (spark.table("silver_inventory_snapshots")
    .join(products, "product_code", "left")
    .withColumn("snapshot_date_key", date_key("snapshot_date"))
    .withColumn("stock_value_inr", (F.col("qty_on_hand") * F.col("unit_cost_inr")).cast("decimal(14,2)"))
    .withColumn("is_near_expiry", (F.col("days_to_expiry") > 0) & (F.col("days_to_expiry") <= near_expiry_days))
    .withColumn("is_expired", F.col("days_to_expiry") <= 0)
    .select("snapshot_date_key", "depot_code", "product_code", "batch_no", "expiry_date",
            "qty_on_hand", "stock_value_inr", "days_to_expiry", "expiry_bucket",
            "stock_status", "is_near_expiry", "is_expired"))
write_table(fact_inv, "fact_inventory_batch")

# CELL ********************
# gold_daily_alerts: one row per day x depot. Power Automate reads the latest
# day and emails depot managers when any threshold is crossed.

ship_daily = (fact_shipment.groupBy("dispatch_date_key", "depot_code")
    .agg(F.count("*").alias("shipments"),
         F.sum(F.col("is_otif").cast("int")).alias("otif_shipments"),
         F.sum(F.col("has_excursion").cast("int")).alias("excursion_shipments"),
         F.sum("excursion_minutes").alias("excursion_minutes"))
    .withColumnRenamed("dispatch_date_key", "date_key"))

latest_inv = (fact_inv.groupBy("snapshot_date_key", "depot_code")
    .agg(F.sum(F.when(F.col("is_near_expiry"), F.col("stock_value_inr")).otherwise(0)).alias("near_expiry_value_inr"),
         F.sum(F.when(F.col("is_expired"), F.col("stock_value_inr")).otherwise(0)).alias("expired_value_inr")))

# A single day at a depot can have only a handful of shipments, so OTIF is
# judged on a rolling 7 dispatch days to avoid alerting on noise.
w7 = Window.partitionBy("depot_code").orderBy("date_key").rowsBetween(-6, 0)
alerts = (ship_daily
    .withColumn("otif_pct", F.round(F.col("otif_shipments") / F.col("shipments") * 100, 1))
    .withColumn("otif_7d_pct", F.round(F.sum("otif_shipments").over(w7) / F.sum("shipments").over(w7) * 100, 1))
    .join(latest_inv.withColumnRenamed("snapshot_date_key", "date_key"), ["date_key", "depot_code"], "left")
    .withColumn("alert_excursion", F.col("excursion_shipments") > 0)
    .withColumn("alert_otif", F.col("otif_7d_pct") < otif_alert_pct)
    .withColumn("alert_any", F.col("alert_excursion") | F.col("alert_otif")))
write_table(alerts, "gold_daily_alerts")

for t in ["dim_date", "dim_product", "dim_distributor", "dim_depot", "fact_sales_line", "fact_shipment", "fact_inventory_batch", "gold_daily_alerts"]:
    print(t, spark.table(t).count())
