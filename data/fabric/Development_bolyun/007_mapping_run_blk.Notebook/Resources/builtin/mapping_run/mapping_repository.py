"""Delta persistence: run history, stage events, row issues, and idempotent candidate, Quarantine,
Gold and lineage writes.

META tables hold identifiers, counts and error codes only; never source values. Real rows live in
the Gold-side candidate and quarantine tables (restricted access).
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator, Optional
from uuid import NAMESPACE_URL, uuid4, uuid5

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType, LongType, StringType, StructField, StructType, TimestampType,
)

from . import mapping_config as config
from . import mapping_errors as errors


_COMMIT_TAG_CONF = "spark.databricks.delta.commitInfo.userMetadata"


def _s(name: str, nullable: bool = True) -> StructField:
    return StructField(name, StringType(), nullable)


RUN_SCHEMA = StructType([
    _s("mapping_run_id", False), _s("idempotency_key", False), _s("request_fingerprint", False),
    StructField("attempt_no", IntegerType(), False), _s("pipeline_run_id"),
    _s("file_id", False), _s("batch_id", False), _s("silver_snapshot_id", False),
    _s("source_schema_id", False), _s("source_schema_revision"), _s("source_schema_sha256", False),
    _s("dq_run_id", False), _s("dq_rule_revision", False),
    _s("mapping_release_id", False), _s("mapping_revision", False),
    _s("target_model_id", False), _s("target_model_revision", False),
    _s("package_sha256"), _s("type_inference_run_id"), _s("type_profile_sha256"), _s("type_profile_check"),
    _s("authorization_ref"), _s("execution_mode", False),
    _s("engine_version", False), _s("transform_registry_version", False),
    _s("status", False),
    StructField("input_count", LongType(), True), StructField("gold_write_count", LongType(), True),
    StructField("quarantine_count", LongType(), True),
    StructField("started_at", TimestampType(), False), StructField("finished_at", TimestampType(), True),
    _s("failure_stage"), _s("error_code"), _s("error_detail"),
    StructField("silver_delta_version", LongType(), True),
    _s("details_json"),
])
EVENT_SCHEMA = StructType([
    _s("stage_event_id", False), _s("mapping_run_id", False), StructField("attempt_no", IntegerType(), False),
    _s("stage_name", False), _s("event_type", False), StructField("event_at", TimestampType(), False),
    StructField("input_count", LongType(), True), StructField("success_count", LongType(), True),
    StructField("failure_count", LongType(), True),
    _s("error_code"), _s("error_detail"), _s("details_json"), _s("execution_mode", False),
])
GOLD_LOAD_SCHEMA = StructType([
    _s("gold_load_run_id", False), _s("mapping_run_id", False), _s("idempotency_key", False),
    StructField("attempt_no", IntegerType(), False), _s("pipeline_run_id"),
    _s("authorization_ref"), _s("execution_mode", False), _s("package_sha256", False),
    _s("status", False),
    StructField("candidate_count", LongType(), True), StructField("gold_write_count", LongType(), True),
    StructField("started_at", TimestampType(), False), StructField("finished_at", TimestampType(), True),
    _s("failure_stage"), _s("error_code"), _s("error_detail"), _s("details_json"),
])
ISSUE_SCHEMA = StructType([
    _s("mapping_run_id", False), _s("idempotency_key", False), _s("source_record_id", False),
    _s("stage_name", False), _s("target_table", False), _s("target_column"), _s("rule_id"),
    _s("error_code", False), _s("error_detail"), _s("disposition", False),
    StructField("created_at", TimestampType(), False),
])


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def run_id_for(idempotency_key: str, attempt_no: int) -> str:
    """Deterministic per attempt, so a re-delivered attempt cannot create a second run row."""
    return str(uuid5(NAMESPACE_URL, f"maps-mapping-run:{idempotency_key}:{attempt_no}"))


def _append_or_create(spark: Any, frame: Any, table: str) -> None:
    frame.write.format("delta").mode("append").saveAsTable(table)


def _upsert(spark: Any, row: dict[str, Any], schema: StructType, table: str, keys: list[str]) -> None:
    source = spark.createDataFrame([{f.name: row.get(f.name) for f in schema.fields}], schema=schema)
    if not spark.catalog.tableExists(table):
        source.write.format("delta").mode("overwrite").saveAsTable(table)
        return
    condition = " AND ".join(f"target.`{k}` = source.`{k}`" for k in keys)
    DeltaTable.forName(spark, table).alias("target").merge(source.alias("source"), condition) \
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def prior_attempts(spark: Any, idempotency_key: str) -> list[dict[str, Any]]:
    table = config.MAPPING_RUN_TABLE
    if not spark.catalog.tableExists(table):
        return []
    return [row.asDict(recursive=True)
            for row in spark.table(table).filter(F.col("idempotency_key") == idempotency_key).collect()]


def mapping_run(spark: Any, mapping_run_id: str) -> Optional[dict[str, Any]]:
    """Exactly the requested run's summary row; never "the latest" one."""
    table = config.MAPPING_RUN_TABLE
    if not spark.catalog.tableExists(table):
        return None
    rows = spark.table(table).filter(F.col("mapping_run_id") == mapping_run_id).collect()
    return rows[0].asDict(recursive=True) if len(rows) == 1 else None


def prior_gold_loads(spark: Any, mapping_run_id: str) -> list[dict[str, Any]]:
    table = config.GOLD_LOAD_RUN_TABLE
    if not spark.catalog.tableExists(table):
        return []
    return [row.asDict(recursive=True)
            for row in spark.table(table).filter(F.col("mapping_run_id") == mapping_run_id).collect()]


def uncompleted_gold_loads(spark: Any) -> list[dict[str, Any]]:
    """Attempts of any mapping run that never completed; some may still need a Gold rollback."""
    table = config.GOLD_LOAD_RUN_TABLE
    if not spark.catalog.tableExists(table):
        return []
    done = F.col("status").isin(*config.GOLD_LOAD_COMPLETED_STATUSES)
    return [row.asDict(recursive=True) for row in spark.table(table).filter(~done).collect()]


@contextmanager
def commit_tag(spark: Any, tag: str) -> Iterator[None]:
    """Write ``tag`` into the ``userMetadata`` of every Delta commit made inside the block."""
    previous = spark.conf.get(_COMMIT_TAG_CONF, None)
    spark.conf.set(_COMMIT_TAG_CONF, tag)
    try:
        yield
    finally:
        if previous is None:
            spark.conf.unset(_COMMIT_TAG_CONF)
        else:
            spark.conf.set(_COMMIT_TAG_CONF, previous)


def table_history(spark: Any, table: str) -> list[dict[str, Any]]:
    """The table's Delta commits, oldest first."""
    rows = DeltaTable.forName(spark, table).history() \
        .select("version", "operation", "operationParameters", "userMetadata").collect()
    return sorted((row.asDict(recursive=True) for row in rows), key=lambda item: item["version"])


def restore_table(spark: Any, table: str, version: int) -> None:
    """Make ``version`` current again with a new RESTORE commit (history is not rewritten)."""
    DeltaTable.forName(spark, table).restoreToVersion(version)


class RunRecorder:
    """Owns the run summary row and appends stage events. Writes immediately so an interrupted
    run leaves its last reached stage behind."""

    schema = RUN_SCHEMA
    table_name = "MAPPING_RUN_TABLE"
    key = "mapping_run_id"

    def __init__(self, spark: Any, run: dict[str, Any]):
        self._spark = spark
        self.run = run

    def save_run(self) -> None:
        try:
            _upsert(self._spark, self.run, self.schema, getattr(config, self.table_name), [self.key])
        except Exception as exc:
            raise errors.WriteError(errors.HISTORY_WRITE_FAILED,
                                    f"run summary write failed: {type(exc).__name__}") from exc

    def update(self, **fields: Any) -> None:
        self.run.update(fields)
        self.save_run()

    def event(self, stage: str, event_type: str, *, input_count: Optional[int] = None,
              success_count: Optional[int] = None, failure_count: Optional[int] = None,
              error_code: Optional[str] = None, error_detail: Optional[str] = None,
              details: Optional[dict[str, Any]] = None) -> None:
        self.record_events((stage, event_type, dict(input_count=input_count, success_count=success_count,
            failure_count=failure_count, error_code=error_code, error_detail=error_detail, details=details)))

    def record_events(self, *events: tuple[str, str, dict[str, Any]]) -> None:
        """Store adjacent events when no work takes place between them."""
        rows = [self._event_row(stage, event_type, **fields) for stage, event_type, fields in events]
        try:
            frame = self._spark.createDataFrame(rows, schema=EVENT_SCHEMA)
            _append_or_create(self._spark, frame, config.MAPPING_STAGE_EVENT_TABLE)
        except Exception as exc:
            raise errors.WriteError(errors.HISTORY_WRITE_FAILED,
                                    f"stage event write failed: {type(exc).__name__}") from exc

    def _event_row(self, stage: str, event_type: str, *, input_count: Optional[int] = None,
                   success_count: Optional[int] = None, failure_count: Optional[int] = None,
                   error_code: Optional[str] = None, error_detail: Optional[str] = None,
                   details: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        return {
            "stage_event_id": str(uuid4()),
            "mapping_run_id": self.run["mapping_run_id"],
            "attempt_no": self.run["attempt_no"],
            "stage_name": stage,
            "event_type": event_type,
            "event_at": utc_now(),
            "input_count": input_count, "success_count": success_count, "failure_count": failure_count,
            "error_code": error_code, "error_detail": error_detail,
            "details_json": json.dumps(details, sort_keys=True) if details else None,
            "execution_mode": self.run["execution_mode"],
        }


class GoldLoadRecorder(RunRecorder):
    """History of one Gold load attempt. Its stage events share the mapping run's event table and
    ``mapping_run_id``; ``attempt_no`` there is the Gold load attempt and ``details_json`` carries
    ``gold_load_run_id``."""

    schema = GOLD_LOAD_SCHEMA
    table_name = "GOLD_LOAD_RUN_TABLE"
    key = "gold_load_run_id"

    def event(self, stage: str, event_type: str, **kwargs: Any) -> None:
        kwargs["details"] = {**(kwargs.get("details") or {}), "gold_load_run_id": self.run["gold_load_run_id"]}
        super().event(stage, event_type, **kwargs)


def ensure_table(spark: Any, table: str, columns: list[tuple[str, str, bool]]) -> None:
    """Create a Delta table from ``(name, type, nullable)`` columns if missing, or add the columns an
    existing table does not have yet. Existing columns are never changed (types are checked by the
    callers before any write)."""
    schema_name = table.rsplit(".", 1)[0]
    if not spark.catalog.tableExists(table):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
        builder = DeltaTable.createIfNotExists(spark).tableName(table)
        for name, data_type, nullable in columns:
            builder = builder.addColumn(name, dataType=data_type, nullable=nullable)
        builder.execute()
        return
    present = {name.casefold() for name in spark.table(table).columns}
    missing = [f"`{name}` {data_type}" for name, data_type, _ in columns if name.casefold() not in present]
    if missing:
        spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(missing)})")


def merge_into_gold(spark: Any, rows: Any, table: str, pk_columns: tuple[str, ...]) -> None:
    """Idempotent upsert on the Target primary key. The same rows applied twice change nothing."""
    condition = " AND ".join(f"target.`{c}` = source.`{c}`" for c in pk_columns)
    DeltaTable.forName(spark, table).alias("target").merge(rows.alias("source"), condition) \
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def insert_missing(spark: Any, frame: Any, table: str, key_columns: tuple[str, ...], *,
                   scope: Optional[dict[str, str]] = None) -> None:
    """Append-only AND repeat-safe: insert rows whose key is not already present; never update or delete.

    Used for Quarantine, lineage and row issues, which are keyed by ``mapping_run_id`` (+ Target
    table, record id, ...). A retry is a new attempt with a new run id, so earlier attempts' rows
    are kept. Calling the same stage again with the SAME run id inserts nothing for keys already
    written, so the rows are not duplicated, even after a partial earlier write.
    When every incoming row shares the same run and Target, pass those constants for Delta file pruning.

    Limits: Delta has no unique constraint; this is a MERGE with only a ``WHEN NOT MATCHED INSERT``
    clause. Two concurrent executions of the same run id are serialized only by Delta's optimistic
    concurrency (one may fail and be retried). The first write to a missing table is a plain
    append that creates it. ``frame`` must not contain duplicate keys. Cost: the MERGE reads
    existing rows with the same run id.
    """
    if not spark.catalog.tableExists(table):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {table.rsplit('.', 1)[0]}")
        frame.write.format("delta").mode("append").saveAsTable(table)
        return
    condition = " AND ".join(f"target.`{c}` <=> source.`{c}`" for c in key_columns)
    if scope:
        condition = F.expr(condition)
        for key, value in scope.items():
            condition = condition & F.col(f"target.`{key}`").eqNullSafe(F.lit(value))
    DeltaTable.forName(spark, table).alias("target").merge(frame.alias("source"), condition) \
        .whenNotMatchedInsertAll().execute()


def count_run_by_target(spark: Any, table: str, mapping_run_id: str) -> dict[str, int]:
    if not spark.catalog.tableExists(table):
        return {}
    rows = (spark.table(table).where(F.col("mapping_run_id") == mapping_run_id)
            .groupBy("target_table").count().collect())
    return {row["target_table"]: row["count"] for row in rows}


def count_run(spark: Any, table: str, mapping_run_id: str, target_table: str) -> int:
    if not spark.catalog.tableExists(table):
        return 0
    return spark.table(table).filter(
        (F.col("mapping_run_id") == mapping_run_id) & (F.col("target_table") == target_table)).count()
