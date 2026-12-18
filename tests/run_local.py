"""
Runs the four Fabric notebooks end to end on a laptop with plain PySpark.

    pip install pyspark==3.5.3
    python data_generator/generate_data.py
    python tests/run_local.py

Tables are written as Parquet into ./spark-warehouse (Delta is used in Fabric).
Gold tables are exported to data/gold_sample/ as CSV for quick inspection.
"""
import os
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
os.environ["PHARMA_TABLE_FORMAT"] = "parquet"
sys.path.insert(0, str(ROOT / "fabric" / "lib"))

from pyspark.sql import SparkSession  # noqa: E402

shutil.rmtree(ROOT / "spark-warehouse", ignore_errors=True)
spark = (SparkSession.builder.master("local[2]").appName("pharma-local")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

NOTEBOOKS = ["nb_01_bronze_ingest", "nb_02_silver_transform", "nb_03_gold_model", "nb_04_data_quality"]


def run(nb, **params):
    src = (ROOT / "fabric" / "notebooks" / f"{nb}.py").read_text()
    print(f"\n===== {nb} {params} =====")
    g = {"spark": spark, "__name__": "__notebook__"}
    # parameter cell first, then the injected overrides (like a pipeline does)
    marker = "# CELL ********************"
    split_at = src.index(marker, src.index("# PARAMETERS"))
    exec(src[:split_at], g)      # parameter cell defaults
    g.update(params)             # pipeline overrides
    exec(src[split_at:], g)


run("nb_01_bronze_ingest", batch_id="b001")
run("nb_02_silver_transform", batch_id="b001")
run("nb_03_gold_model")
run("nb_04_data_quality", batch_id="b001")

# re-run bronze: incremental logic must find no new files
run("nb_01_bronze_ingest", batch_id="b002")

out = ROOT / "data" / "gold_sample"
out.mkdir(parents=True, exist_ok=True)
for t in ["dim_date", "dim_product", "dim_distributor", "dim_depot", "fact_sales_line",
          "fact_shipment", "fact_inventory_batch", "gold_daily_alerts", "dq_check_results",
          "silver_rejected_order_lines"]:
    spark.table(t).toPandas().to_csv(out / f"{t}.csv", index=False)
print(f"\nGold sample exported to {out}")
