"""Reads of the Gold load history and persistence of the export results.

``target_export`` holds identifiers, object paths, counts, digests and error codes; never values.
"""

from __future__ import annotations

from typing import Any, Optional

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

from mapping_run import mapping_config as config
from mapping_run import mapping_repository

from . import export_config

KEY_COLUMNS = ("gold_load_run_id", "target_table")


def _s(name: str, nullable: bool = True) -> StructField:
    return StructField(name, StringType(), nullable)


EXPORT_SCHEMA = StructType([
    _s("gold_load_run_id", False), _s("target_table", False), _s("target_table_id"),
    _s("mapping_run_id", False), _s("customer_id", False), _s("batch_id", False),
    _s("mapping_release_id", False), _s("target_version"), _s("target_model_revision", False),
    _s("status", False), StructField("downloadable", BooleanType(), False),
    _s("object_key"), _s("file_uri"),
    StructField("row_count", LongType(), True), StructField("file_size_bytes", LongType(), True),
    _s("file_sha256"), _s("error_code"), _s("error_detail"), _s("pipeline_run_id"),
    StructField("attempt_no", IntegerType(), False), StructField("updated_at", TimestampType(), False),
])


def gold_load_run(spark: Any, gold_load_run_id: str) -> Optional[dict[str, Any]]:
    """Exactly the named Gold load attempt; never "the latest" one."""
    table = config.GOLD_LOAD_RUN_TABLE
    if not spark.catalog.tableExists(table):
        return None
    rows = spark.table(table).filter(F.col("gold_load_run_id") == gold_load_run_id).collect()
    return rows[0].asDict(recursive=True) if len(rows) == 1 else None


def export_rows(spark: Any, gold_load_run_id: str) -> dict[str, dict[str, Any]]:
    """The recorded results of one Gold load run, by Target table."""
    table = export_config.TARGET_EXPORT_TABLE
    if not spark.catalog.tableExists(table):
        return {}
    rows = spark.table(table).filter(F.col("gold_load_run_id") == gold_load_run_id).collect()
    return {row["target_table"]: row.asDict(recursive=True) for row in rows}


def save_rows(spark: Any, rows: list[dict[str, Any]]) -> None:
    """Insert or replace one row per (Gold load run, Target) in a single commit."""
    if not rows:
        return
    table = export_config.TARGET_EXPORT_TABLE
    mapping_repository.ensure_table(spark, table, [
        (f.name, f.dataType.simpleString(), f.nullable) for f in EXPORT_SCHEMA.fields])
    source = spark.createDataFrame([{f.name: row.get(f.name) for f in EXPORT_SCHEMA.fields} for row in rows],
                                   schema=EXPORT_SCHEMA)
    condition = " AND ".join(f"target.`{k}` = source.`{k}`" for k in KEY_COLUMNS)
    DeltaTable.forName(spark, table).alias("target").merge(source.alias("source"), condition) \
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
