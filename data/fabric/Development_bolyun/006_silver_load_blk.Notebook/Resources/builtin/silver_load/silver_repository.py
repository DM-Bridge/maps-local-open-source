"""Delta persistence and lookups for Silver load history and DQ publication state."""

from datetime import datetime, timezone
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

from . import silver_config

_HISTORY_SCHEMA = StructType([
    StructField("silver_load_run_id", StringType(), False),
    StructField("attempt_no", IntegerType(), False),
    StructField("pipeline_run_id", StringType(), False),
    StructField("file_id", StringType(), False),
    StructField("source_batch_id", StringType(), False),
    StructField("dq_run_id", StringType(), False),
    StructField("candidate_table", StringType(), False),
    StructField("silver_table", StringType(), False),
    StructField("run_status", StringType(), False),
    StructField("started_at", TimestampType(), False),
    StructField("completed_at", TimestampType(), True),
    StructField("failed_stage", StringType(), True),
    StructField("error_code", StringType(), True),
    StructField("loaded_row_count", LongType(), True),
    # Publication manifest (added for mapping); all nullable so legacy rows stay valid but ineligible.
    StructField("silver_snapshot_id", StringType(), True),
    StructField("silver_delta_version", LongType(), True),
    StructField("copy_status", StringType(), True),
    StructField("candidate_row_count", LongType(), True),
    StructField("schema_id", StringType(), True),
    StructField("schema_hash", StringType(), True),
    # DQ attempt whose candidate was loaded; a retry of the same DQ run is loaded again.
    StructField("dq_attempt_no", IntegerType(), True),
])

# Additive columns that an already existing history table may lack: name -> SQL type.
_ADDED_COLUMNS = {
    "silver_snapshot_id": "STRING", "silver_delta_version": "BIGINT", "copy_status": "STRING",
    "candidate_row_count": "BIGINT", "schema_id": "STRING", "schema_hash": "STRING",
    "dq_attempt_no": "INT",
}


class VersionAttributionError(RuntimeError):
    """The Delta commit of a Silver publication could not be attributed to exactly one version."""


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def upsert_load_history(spark: Any, record: dict[str, Any]) -> None:
    """Upsert the current state of one Silver load attempt."""
    required = [field.name for field in _HISTORY_SCHEMA.fields if not field.nullable]
    missing = [name for name in required if record.get(name) is None]
    if missing:
        raise ValueError(f"Silver load history fields are missing: {missing}")
    row = {field.name: record.get(field.name) for field in _HISTORY_SCHEMA.fields}
    source = spark.createDataFrame([row], schema=_HISTORY_SCHEMA)
    table = silver_config.SILVER_LOAD_HISTORY_TABLE
    if not spark.catalog.tableExists(table):
        source.write.format("delta").mode("overwrite").saveAsTable(table)
        return
    _ensure_history_columns(spark, table)
    target = DeltaTable.forName(spark, table)
    target.alias("target").merge(
        source.alias("source"),
        "target.silver_load_run_id = source.silver_load_run_id "
        "AND target.attempt_no = source.attempt_no",
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def _ensure_history_columns(spark: Any, table: str) -> None:
    """Additive schema evolution of an existing history table: nullable columns only, never
    drops or rewrites anything. Legacy rows keep NULL, which the mapping gate treats as
    'no snapshot' (fail-closed)."""
    existing = {name.lower() for name in spark.table(table).columns}
    missing = [(n, t) for n, t in _ADDED_COLUMNS.items() if n.lower() not in existing]
    if missing:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (" + ", ".join(f"{n} {t}" for n, t in missing) + ")")


def lookup_registered_schema(spark: Any, file_id: str, schema_id: str) -> tuple[str | None, str | None]:
    """(schema_id, schema_hash) from the schema registry iff it still maps this file to the very
    schema the DQ run used; otherwise (schema_id, None). Nothing is inferred or recomputed."""
    table = silver_config.FILE_SCHEMA_MAPPING_TABLE
    if not spark.catalog.tableExists(table):
        return schema_id, None
    rows = spark.table(table).filter(F.col("file_id") == file_id).collect()
    if len(rows) != 1 or rows[0]["schema_id"] != schema_id:
        return schema_id, None
    return schema_id, rows[0]["schema_hash"]


def find_commit_version(spark: Any, table: str, token: str) -> int:
    """Delta version of the ONE commit on ``table`` whose userMetadata equals ``token``.

    Attribution by an identifier written by the publishing write itself, so a concurrent write
    to the same table cannot be mistaken for it (unlike reading the newest history row).
    NOT VERIFIED on Fabric: that ``userMetadata`` is stored and returned by DESCRIBE HISTORY. If
    zero or several commits match, raise: no snapshot may be issued without a proven version.
    """
    rows = spark.sql(f"DESCRIBE HISTORY {table}").filter(F.col("userMetadata") == token)         .select("version").collect()
    versions = sorted({int(row["version"]) for row in rows})
    if len(versions) != 1:
        raise VersionAttributionError(
            f"expected exactly one Delta commit carrying the publication token, found {len(versions)}")
    return versions[0]


def read_at_version(spark: Any, table: str, version: int) -> Any:
    return spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(version)}")


def load_attempts(spark: Any, silver_load_run_id: str) -> list[dict[str, Any]]:
    table = silver_config.SILVER_LOAD_HISTORY_TABLE
    if not spark.catalog.tableExists(table):
        return []
    return [
        row.asDict(recursive=True)
        for row in spark.table(table).filter(F.col("silver_load_run_id") == silver_load_run_id).collect()
    ]


def latest_dq_attempt(spark: Any, file_id: str) -> dict[str, Any] | None:
    """The newest DQ attempt of the file, successful or not. A tie returns None.

    Every batch counts: the candidate table is per file, so a newer attempt of another
    batch also replaces it.
    """
    table = silver_config.DQ_RUN_HISTORY_TABLE
    if not spark.catalog.tableExists(table):
        return None
    rows = [
        row.asDict(recursive=True)
        for row in spark.table(table).filter(F.col("file_id") == file_id).collect()
    ]
    if not rows:
        return None
    rows.sort(key=lambda row: (row["started_at"], row["attempt_no"]), reverse=True)
    first = (rows[0]["started_at"], rows[0]["attempt_no"])
    if len(rows) > 1 and (rows[1]["started_at"], rows[1]["attempt_no"]) == first:
        return None
    return rows[0]


def quarantined_records(spark: Any, publication: dict[str, Any]) -> Any:
    """record_id rows DQ quarantined in this run and attempt."""
    return spark.table(silver_config.QUARANTINE_TABLE).filter(
        (F.col("file_id") == publication["file_id"])
        & (F.col("batch_id") == publication["source_batch_id"])
        & (F.col("dq_run_id") == publication["dq_run_id"])
        & (F.col("attempt_no") == publication["attempt_no"])
    ).select("record_id")
