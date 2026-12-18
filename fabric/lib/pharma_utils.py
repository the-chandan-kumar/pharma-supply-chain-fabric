"""
Shared helpers for the Contoso Pharma medallion notebooks.

In Fabric this file is added to the workspace Environment as a custom
library (Environment -> Custom libraries -> upload .py), so every notebook
can `from pharma_utils import ...`.

TABLE_FORMAT is "delta" in Fabric. The local test runner sets it to "parquet"
so the notebooks can be executed on a laptop without the Delta jars.
"""
import os
from typing import Iterable, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TABLE_FORMAT = os.environ.get("PHARMA_TABLE_FORMAT", "delta")


def list_files(path: str, suffix: str) -> List[str]:
    """List files in a Lakehouse folder (notebookutils in Fabric, os locally)."""
    try:
        from notebookutils import mssparkutils  # available inside Fabric
        return sorted(f.path for f in mssparkutils.fs.ls(path) if f.name.endswith(suffix))
    except ImportError:
        return sorted(os.path.join(path, f) for f in os.listdir(path) if f.endswith(suffix))


def table_exists(spark: SparkSession, name: str) -> bool:
    return spark.catalog.tableExists(name)


def write_table(df: DataFrame, name: str, mode: str = "overwrite", partition_by: Iterable[str] = ()) -> None:
    w = df.write.format(TABLE_FORMAT).mode(mode)
    if mode == "overwrite" and TABLE_FORMAT == "delta":
        w = w.option("overwriteSchema", "true")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.saveAsTable(name)


def upsert(spark: SparkSession, df: DataFrame, name: str, keys: List[str]) -> None:
    """MERGE df into table `name` on `keys` (insert new, update changed)."""
    if not table_exists(spark, name):
        write_table(df, name)
        return
    if TABLE_FORMAT == "delta":
        from delta.tables import DeltaTable
        cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        (DeltaTable.forName(spark, name).alias("t")
            .merge(df.alias("s"), cond)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:  # local fallback: anti-join + union, then rewrite
        existing = spark.table(name)
        kept = existing.join(df.select(*keys), keys, "left_anti")
        merged = kept.unionByName(df, allowMissingColumns=True).cache()
        merged.count()
        write_table(merged, name + "__tmp")
        spark.sql(f"DROP TABLE {name}")
        spark.table(name + "__tmp").write.format(TABLE_FORMAT).saveAsTable(name)
        spark.sql(f"DROP TABLE {name}__tmp")


def with_audit_columns(df: DataFrame, batch_id: str) -> DataFrame:
    """Add lineage columns to every bronze row."""
    return (df.withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_batch_id", F.lit(batch_id)))
