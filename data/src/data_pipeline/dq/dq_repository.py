"""Delta persistence for per-file DQ execution history and rule outcomes."""

from datetime import datetime, timezone
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
    TimestampType,
)

from . import dq_config

_HISTORY_SCHEMA = StructType([
    StructField("pipeline_run_id", StringType(), False),
    StructField("dq_run_id", StringType(), False),
    StructField("attempt_no", IntegerType(), False),
    StructField("file_id", StringType(), False),
    StructField("source_batch_id", StringType(), False),
    StructField("schema_id", StringType(), False),
    StructField("rule_set_version", StringType(), False),
    StructField("cleansing_set_version", StringType(), False),
    StructField("run_kind", StringType(), False),
    StructField("run_status", StringType(), False),
    StructField("started_at", TimestampType(), False),
    StructField("completed_at", TimestampType(), True),
    StructField("failed_stage", StringType(), True),
    StructField("error_code", StringType(), True),
    StructField("publish_status", StringType(), False),
])
_RESULT_SCHEMA = StructType([
    StructField("dq_run_id", StringType(), False),
    StructField("attempt_no", IntegerType(), False),
    StructField("file_id", StringType(), False),
    StructField("source_batch_id", StringType(), False),
    StructField("rule_set_version", StringType(), False),
    StructField("rule_id", StringType(), False),
    StructField("affected_row_count", LongType(), False),
    StructField("evaluated_row_count", LongType(), False),
    StructField("warning_rate", DoubleType(), False),
    StructField("recorded_at", TimestampType(), False),
])
_SEMANTIC_COUNT_FIELDS = (
    "evaluated_count", "null_or_blank_count", "initial_pass_count", "initial_fail_count",
    "cleansed_pass_count", "final_fail_count",
)
_SEMANTIC_RESULT_SCHEMA = StructType([
    StructField("dq_run_id", StringType(), False),
    StructField("attempt_no", IntegerType(), False),
    StructField("file_id", StringType(), False),
    StructField("source_batch_id", StringType(), False),
    StructField("column_position", IntegerType(), False),
    StructField("column_name", StringType(), False),
    StructField("semantic_type", StringType(), False),
    StructField("rule_id", StringType(), False),
    StructField("rule_version", StringType(), False),
    *[StructField(name, LongType(), False) for name in _SEMANTIC_COUNT_FIELDS],
    StructField("final_result", StringType(), False),
    StructField("recorded_at", TimestampType(), False),
])


def _table_exists(spark: Any, table_name: str) -> bool:
    return spark.catalog.tableExists(table_name)


def upsert_run_history(spark: Any, record: dict[str, Any]) -> None:
    """Upsert the current state of one logical DQ attempt."""
    required = [field.name for field in _HISTORY_SCHEMA.fields if not field.nullable]
    missing = [name for name in required if record.get(name) is None]
    if missing:
        raise ValueError(f"Run history fields are missing: {missing}")
    row = {field.name: record.get(field.name) for field in _HISTORY_SCHEMA.fields}
    row["started_at"] = row["started_at"] or datetime.now(timezone.utc).replace(tzinfo=None)
    source = spark.createDataFrame([row], schema=_HISTORY_SCHEMA)
    if not _table_exists(spark, dq_config.DQ_RUN_HISTORY_TABLE):
        source.write.format("delta").mode("overwrite").saveAsTable(dq_config.DQ_RUN_HISTORY_TABLE)
        return
    target = DeltaTable.forName(spark, dq_config.DQ_RUN_HISTORY_TABLE)
    target.alias("target").merge(
        source.alias("source"),
        "target.dq_run_id = source.dq_run_id AND target.attempt_no = source.attempt_no",
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def save_rule_results(
    spark: Any,
    summaries: list[dict[str, Any]],
    *,
    dq_run_id: str,
    attempt_no: int,
    file_id: str,
    batch_id: str,
) -> None:
    """Persist per-rule aggregates separately from the compact run history.

    The table is created even when no rule fired, so a clean file still leaves
    the (possibly empty) result table behind instead of silently skipping it.
    """
    recorded_at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [
        (
            dq_run_id, attempt_no, file_id, batch_id,
            item["rule_set_version"], item["rule_id"],
            int(item["affected_row_count"]), int(item["evaluated_row_count"]),
            float(item["warning_rate"]), recorded_at,
        )
        for item in summaries
    ]
    source = spark.createDataFrame(rows, schema=_RESULT_SCHEMA)
    if not _table_exists(spark, dq_config.DQ_RULE_RESULT_TABLE):
        source.write.format("delta").mode("append").saveAsTable(dq_config.DQ_RULE_RESULT_TABLE)
        return
    if not rows:
        return
    target = DeltaTable.forName(spark, dq_config.DQ_RULE_RESULT_TABLE)
    condition = (
        "target.dq_run_id = source.dq_run_id "
        "AND target.attempt_no = source.attempt_no "
        "AND target.rule_id = source.rule_id"
    )
    target.alias("target").merge(source.alias("source"), condition) \
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def save_semantic_results(
    spark: Any,
    results: list[dict[str, Any]],
    *,
    dq_run_id: str,
    attempt_no: int,
    file_id: str,
    batch_id: str,
) -> None:
    """Per-column initial, cleansed and final counts. Nothing to do without targets."""
    if not results:
        return
    identifiers = {
        "dq_run_id": dq_run_id, "attempt_no": attempt_no, "file_id": file_id,
        "source_batch_id": batch_id,
        "recorded_at": datetime.now(timezone.utc).replace(tzinfo=None),
    }
    rows = [
        tuple({**item, **identifiers}[field.name] for field in _SEMANTIC_RESULT_SCHEMA.fields)
        for item in results
    ]
    source = spark.createDataFrame(rows, schema=_SEMANTIC_RESULT_SCHEMA)
    table = dq_config.DQ_SEMANTIC_RESULT_TABLE
    if not _table_exists(spark, table):
        source.write.format("delta").mode("append").saveAsTable(table)
        return
    condition = (
        "target.dq_run_id = source.dq_run_id "
        "AND target.attempt_no = source.attempt_no "
        "AND target.column_position = source.column_position"
    )
    DeltaTable.forName(spark, table).alias("target") \
        .merge(source.alias("source"), condition) \
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def save_semantic_details(
    spark: Any,
    details: Any,
    *,
    dq_run_id: str,
    attempt_no: int,
    file_id: str,
    batch_id: str,
) -> None:
    """Replace this attempt's per-row outcomes (record IDs and rule IDs, no values)."""
    if details is None:
        return
    # Both values are checked by the caller: a canonical UUID and a positive integer.
    scope = f"dq_run_id = '{dq_run_id}' AND attempt_no = {int(attempt_no)}"
    frame = details.selectExpr(
        f"'{dq_run_id}' AS dq_run_id",
        f"CAST({int(attempt_no)} AS INT) AS attempt_no",
        "*",
    ).withColumn("file_id", F.lit(file_id)) \
        .withColumn("source_batch_id", F.lit(batch_id)) \
        .withColumn("recorded_at", F.current_timestamp())
    table = dq_config.DQ_SEMANTIC_DETAIL_TABLE
    writer = frame.write.format("delta")
    if _table_exists(spark, table):
        writer = writer.mode("overwrite").option("replaceWhere", scope)
    else:
        writer = writer.mode("errorifexists")
    writer.saveAsTable(table)
