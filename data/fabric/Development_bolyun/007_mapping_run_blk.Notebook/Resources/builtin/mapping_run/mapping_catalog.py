"""Fabric-backed implementations of the snapshot, schema and DQ interfaces, plus the snapshot reader.

Facts checked against ``origin/develop`` (not assumed):
- ``dq_run_history`` records the DQ run that checked BRONZE and published a CANDIDATE (``schema_id``,
  ``rule_set_version``, ``run_status``, ``publish_status``). It does not mention Silver.
- ``silver_load_history`` has one row per load attempt. Silver Load now records, per attempt,
  ``silver_snapshot_id``, ``silver_delta_version``, ``copy_status``, ``candidate_row_count``,
  ``schema_id`` and ``schema_hash`` (legacy rows and a not-yet-evolved table have none, so they are
  rejected: ``SILVER_SNAPSHOT_CONTRACT_UNAVAILABLE`` / ``SILVER_SNAPSHOT_NOT_REPRODUCIBLE``).
  Mappable means run_status SUCCEEDED + copy_status COMPLETED + snapshot id + Delta version,
  and then an exact ``VERSION AS OF`` read. There is no separate PUBLISHED column.
- ``file_schema_mapping`` maps file_id -> schema_id/schema_hash; ``schema_definition`` holds the
  ordered columns of a schema_id.

The history is a manifest. Silver data is read by ``read_snapshot`` at the recorded Delta version.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Optional

from pyspark.sql import functions as F

from . import mapping_config as config
from . import mapping_errors as errors
from .mapping_contracts import (
    SNAPSHOT_PUBLISHED, DqRunInfo, SilverSnapshot, SourceSchema,
)

CANDIDATE_PUBLISHED = "CANDIDATE_PUBLISHED"
# Columns Silver Load writes into silver_load_history for this contract (absent in legacy tables/rows).
REQUIRED_HISTORY_COLUMNS = ("silver_snapshot_id", "silver_delta_version", "copy_status", "schema_id", "schema_hash")
# Status vocabulary mapping. The existing run_status stays the single source of truth.
_STATUS_MAP = {"RUNNING": "PUBLISHING", "SUCCEEDED": SNAPSHOT_PUBLISHED, "FAILED": "FAILED"}
_TABLE_NAME = re.compile(r"^[A-Za-z0-9_]+(\.[A-Za-z0-9_]+){0,2}$")


def latest_scoped_attempt(spark: Any, table: str, file_id: str, batch_id: str) -> Optional[dict[str, Any]]:
    """Select the newest scoped attempt, including running and failed rows. Ties block."""
    rows = (spark.table(table)
            .filter((F.col("file_id") == file_id) & (F.col("source_batch_id") == batch_id))
            .orderBy(F.desc("started_at"), F.desc("attempt_no")).take(2))
    if not rows or rows[0]["started_at"] is None or rows[0]["attempt_no"] is None:
        return None
    if len(rows) == 2 and (rows[0]["started_at"], rows[0]["attempt_no"]) == (rows[1]["started_at"], rows[1]["attempt_no"]):
        return None
    return rows[0].asDict(recursive=True)


def _latest(rows: list[dict[str, Any]]) -> Optional[dict[str, Any]]:
    if not rows:
        return None
    return max(rows, key=lambda row: (row.get("completed_at") or datetime.min, row.get("attempt_no") or 0))


class FabricSilverSnapshotCatalog:
    """Reads publication rows from ``silver_load_history`` (location from ``mapping_config``)."""

    def __init__(self, spark: Any):
        self._spark = spark

    def get_snapshot(self, file_id: str, batch_id: str, silver_snapshot_id: str) -> Optional[SilverSnapshot]:
        spark = self._spark
        table = config.SILVER_LOAD_HISTORY_TABLE
        if not spark.catalog.tableExists(table):
            return None
        history = spark.table(table)
        missing = [name for name in REQUIRED_HISTORY_COLUMNS if name not in history.columns]
        if missing:
            raise errors.GateError(
                errors.SILVER_SNAPSHOT_CONTRACT_UNAVAILABLE,
                "silver_load_history lacks the snapshot columns: " + ", ".join(missing),
                stage=config.STAGE_GATE)
        rows = [r.asDict(recursive=True) for r in history.filter(
            (F.col("file_id") == file_id) & (F.col("source_batch_id") == batch_id)
            & (F.col("silver_snapshot_id") == silver_snapshot_id)).collect()]
        latest = _latest(rows)
        if latest is None:
            return None
        return SilverSnapshot(
            status=_STATUS_MAP.get(latest["run_status"], latest["run_status"]),
            silver_snapshot_id=silver_snapshot_id, file_id=file_id, batch_id=batch_id,
            table=latest["silver_table"], dq_run_id=latest["dq_run_id"],
            schema_id=latest.get("schema_id"), schema_hash=latest.get("schema_hash"),
            delta_version=latest.get("silver_delta_version"), row_count=latest.get("loaded_row_count"),
            copy_status=latest.get("copy_status"),
        )


class FabricSchemaCatalog:
    def __init__(self, spark: Any):
        self._spark = spark

    def get_schema(self, file_id: str) -> Optional[SourceSchema]:
        spark = self._spark
        if not (spark.catalog.tableExists(config.FILE_SCHEMA_MAPPING_TABLE)
                and spark.catalog.tableExists(config.SCHEMA_DEFINITION_TABLE)):
            return None
        mapped = spark.table(config.FILE_SCHEMA_MAPPING_TABLE).filter(F.col("file_id") == file_id).collect()
        if len(mapped) != 1:
            return None
        schema_id, schema_hash = mapped[0]["schema_id"], mapped[0]["schema_hash"]
        columns = (spark.table(config.SCHEMA_DEFINITION_TABLE)
                   .filter(F.col("schema_id") == schema_id).orderBy("column_position").collect())
        if not columns:
            return None
        return SourceSchema(schema_id, schema_hash, tuple(row["column_name"] for row in columns))


def compute_type_profile_sha256(rows: list[dict[str, Any]]) -> str:
    """Fingerprint of the type-inference outcome that an AI mapping draft could have relied on.

    Deliberately separate from ``schema_hash`` (which never includes inference). Normalization:
    one object per column {column_position (int), column_name, inferred_data_type,
    inference_status}, sorted by column_position, serialized as JSON (sort_keys, no spaces,
    ensure_ascii=False, UTF-8), then sha256 hex. Sampling details, method, reason and timestamps
    are excluded, so a re-run that reaches the same conclusions keeps the same hash.

    LIMIT: this fingerprints a profile as it is read NOW. It is not a reference to an immutable
    snapshot, so on its own it cannot prove which profile an AI draft was built from.
    """
    import hashlib  # noqa: PLC0415
    import json  # noqa: PLC0415

    payload = [
        {"column_position": int(r["column_position"]), "column_name": r["column_name"],
         "inferred_data_type": r["inferred_data_type"], "inference_status": r["inference_status"]}
        for r in sorted(rows, key=lambda r: int(r["column_position"]))
    ]
    text = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class FabricTypeProfileCatalog:
    """Reads ``file_type_inference``. That table is updated in place (MERGE) and has no run id, so
    it can only tell what the inference says NOW; a different hash means the inference changed."""

    def __init__(self, spark: Any):
        self._spark = spark

    def get_profile_sha256(self, file_id: str, batch_id: str, schema_id: str) -> Optional[str]:
        spark = self._spark
        if not spark.catalog.tableExists(config.FILE_TYPE_INFERENCE_TABLE):
            return None
        rows = [r.asDict() for r in spark.table(config.FILE_TYPE_INFERENCE_TABLE).filter(
            (F.col("file_id") == file_id) & (F.col("batch_id") == batch_id)
            & (F.col("schema_id") == schema_id)).collect()]
        return compute_type_profile_sha256(rows) if rows else None


class FabricDqCatalog:
    def __init__(self, spark: Any):
        self._spark = spark

    def get_run(self, dq_run_id: str) -> Optional[DqRunInfo]:
        spark = self._spark
        if not spark.catalog.tableExists(config.DQ_RUN_HISTORY_TABLE):
            return None
        rows = [row.asDict(recursive=True)
                for row in spark.table(config.DQ_RUN_HISTORY_TABLE).filter(F.col("dq_run_id") == dq_run_id).collect()]
        latest = _latest(rows)
        if latest is None:
            return None
        return DqRunInfo(dq_run_id=dq_run_id, run_status=latest["run_status"],
                         publish_status=str(latest.get("publish_status")), file_id=latest["file_id"],
                         batch_id=latest["source_batch_id"], rule_revision=latest["rule_set_version"],
                         schema_id=latest.get("schema_id"))


def read_snapshot(spark: Any, snapshot: SilverSnapshot) -> Any:
    """Read the Silver table AT the snapshot's Delta version (Delta time travel).

    Fails with ``SILVER_SNAPSHOT_UNAVAILABLE`` when that version can no longer be read (for
    example its files were vacuumed or the log expired). Never falls back to the current table.
    """
    if (not isinstance(snapshot.table, str) or not _TABLE_NAME.fullmatch(snapshot.table)
            or type(snapshot.delta_version) is not int or snapshot.delta_version < 0):
        raise errors.GateError(errors.SILVER_SNAPSHOT_NOT_REPRODUCIBLE,
                               "snapshot has no readable table/version", stage=config.STAGE_BIND)
    try:
        frame = spark.sql(f"SELECT * FROM {snapshot.table} VERSION AS OF {int(snapshot.delta_version)}")
        frame.columns  # forces analysis, so a missing version fails here
        return frame
    except Exception as exc:
        raise errors.GateError(errors.SILVER_SNAPSHOT_UNAVAILABLE,
                               f"Silver version {int(snapshot.delta_version)} could not be read: "
                               f"{type(exc).__name__}", stage=config.STAGE_BIND) from exc


class SparkTextPackageReader:
    """Reads one package file as text. The URI comes from the authorization response, never from config."""

    def __init__(self, spark: Any):
        self._spark = spark

    def read_text(self, uri: str) -> str:
        rows = self._spark.read.option("wholetext", True).text(uri).collect()
        return "".join(row[0] for row in rows)
