"""Promote one DQ candidate table to its Silver Delta table, safely and repeatably.

Contract
- Input: ``LH_MAPS_SILVER__candidate.candidate_file_{id}`` published by DQ, plus a DQ run in
  ``dq_run_history`` with ``SUCCEEDED`` + ``CANDIDATE_PUBLISHED``. Quarantine is never read:
  the load is identical whether zero or many rows were quarantined.
- Output: ``LH_MAPS_SILVER__dbo.silver_file_{id}`` (latest published result for the file) and one
  ``LH_MAPS_META__dbo.silver_load_history`` row per attempt.
- Each successful publication gets a new ``silver_snapshot_id`` and the exact Delta version of
  the publishing commit (``silver_delta_version``), attributed through a token written into that
  commit's ``userMetadata``. If the version cannot be proven the attempt FAILS: no snapshot is
  issued (see docs/silver-snapshot-and-record-id.md).
- Candidate is never modified or deleted, so a failed or repeated load loses nothing.
- Silver is replaced by a single Delta overwrite from a validated staging table; a failed
  load leaves the previous Silver content untouched.
"""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID, uuid4, uuid5

from pyspark.sql import functions as F

from . import silver_config
from .silver_repository import (
    find_commit_version,
    latest_candidate_publication,
    load_attempts,
    lookup_registered_schema,
    read_at_version,
    upsert_load_history,
    utc_now,
)

_NAMESPACE = UUID("5b0f0c0e-6a3d-4f0e-9a39-2d8f0c6f7a11")


class CandidateNotReadyError(RuntimeError):
    """The candidate for a file is missing, unpublished, or inconsistent with DQ history."""


class SilverLoadError(RuntimeError):
    """One or more files failed; ``summary`` holds the per-file outcomes."""

    def __init__(self, summary: list[dict[str, Any]]):
        failed = [item["file_id"] for item in summary if item["status"] == "FAILED"]
        super().__init__(f"Silver load failed for {len(failed)} file(s): {failed}")
        self.summary = summary


def silver_load_run_id(batch_id: str, file_id: str, dq_run_id: str) -> str:
    """Deterministic logical run: one per batch, file and DQ run that produced the candidate."""
    return str(uuid5(_NAMESPACE, f"maps-silver-load:{batch_id}:{file_id}:{dq_run_id}"))


def parse_file_ids(value: Any) -> list[str]:
    """Accept a JSON array text or comma-separated ids; keep order, drop duplicates."""
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("["):
            value = json.loads(text)
        else:
            value = [part.strip() for part in text.split(",")]
    if not isinstance(value, (list, tuple)):
        raise ValueError("file_ids must be a JSON array or comma-separated text")
    ids: list[str] = []
    for item in value:
        item = str(item).strip()
        if item and item not in ids:
            ids.append(item)
    if not ids:
        raise ValueError("file_ids must contain at least one file_id")
    return ids


def _scoped(frame: Any, file_id: str, batch_id: str) -> Any:
    return frame.filter(
        (F.col(silver_config.FILE_ID_COLUMN) == file_id)
        & (F.col(silver_config.BATCH_ID_COLUMN) == batch_id)
    )


def _run_ids(frame: Any) -> set[str]:
    rows = frame.select(F.col(silver_config.DQ_RUN_ID_COLUMN)).distinct().collect()
    return {row[0] for row in rows}


def _drop_quietly(spark: Any, table: str) -> None:
    try:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    except Exception as exc:
        print(f"[SILVER_LOAD] staging cleanup failed: {type(exc).__name__}: {exc}")


def load_file_to_silver(
    spark: Any, *, pipeline_run_id: str, batch_id: str, file_id: str
) -> dict[str, Any]:
    """Load one file/batch. Returns a dict with status LOADED or SKIPPED, or raises."""
    for name, value in (("pipeline_run_id", pipeline_run_id), ("batch_id", batch_id), ("file_id", file_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{name} is required")
    candidate_table = silver_config.candidate_table_identifier(file_id)
    silver_table = silver_config.silver_table_identifier(file_id)

    publication = latest_candidate_publication(spark, file_id, batch_id)
    if publication is None:
        raise CandidateNotReadyError(
            f"No successful DQ candidate publication for file_id={file_id}, batch_id={batch_id}. "
            "Run technical_dq first."
        )
    dq_run_id = publication["dq_run_id"]
    if not spark.catalog.tableExists(candidate_table):
        raise CandidateNotReadyError(f"Candidate table not found: {candidate_table}")
    candidate = _scoped(spark.table(candidate_table), file_id, batch_id)
    foreign = _run_ids(candidate) - {dq_run_id}
    if foreign:
        raise CandidateNotReadyError(
            f"Candidate {candidate_table} holds rows from DQ run(s) {sorted(foreign)} but the "
            f"latest published run is {dq_run_id}. Rerun technical_dq for this file."
        )
    expected_count = candidate.count()

    load_run_id = silver_load_run_id(batch_id, file_id, dq_run_id)
    attempts = load_attempts(spark, load_run_id)
    # Only an attempt that recorded a complete manifest counts as an existing publication. A legacy
    # SUCCEEDED row (no snapshot id / version) is NOT back-filled: Silver is reloaded so that a real,
    # attributable snapshot exists. The reload rewrites identical content.
    prior = [
        a for a in attempts
        if a["run_status"] == "SUCCEEDED" and a.get("silver_snapshot_id")
        and a.get("silver_delta_version") is not None
        and a.get("copy_status") == silver_config.COPY_COMPLETED
    ]
    if prior and spark.catalog.tableExists(silver_table):
        loaded = _scoped(spark.table(silver_table), file_id, batch_id)
        if _run_ids(loaded) <= {dq_run_id} and loaded.count() == expected_count:
            return {
                "status": "SKIPPED", "file_id": file_id, "dq_run_id": dq_run_id,
                "silver_table": silver_table, "loaded_row_count": expected_count,
                "silver_snapshot_id": max(prior, key=lambda a: a["attempt_no"])["silver_snapshot_id"],
            }
        # Silver was altered or removed after a successful load: fall through and reload.

    attempt_no = max((a["attempt_no"] for a in attempts), default=0) + 1
    staging = f"{silver_table}__staging_{load_run_id.replace('-', '')}_{attempt_no}"
    silver_snapshot_id = str(uuid4())  # recorded while RUNNING, so an orphaned publication is identifiable
    publish_token = f"maps-silver-snapshot:{silver_snapshot_id}"
    schema_id, schema_hash = lookup_registered_schema(spark, file_id, publication["schema_id"])
    if schema_hash is None:
        print(f"[SILVER_LOAD] schema_hash unavailable for file_id={file_id}; the snapshot will not pass the mapping schema gate")
    history = {
        "silver_load_run_id": load_run_id,
        "attempt_no": attempt_no,
        "pipeline_run_id": pipeline_run_id,
        "file_id": file_id,
        "source_batch_id": batch_id,
        "dq_run_id": dq_run_id,
        "candidate_table": candidate_table,
        "silver_table": silver_table,
        "run_status": "RUNNING",
        "started_at": utc_now(),
        "completed_at": None,
        "failed_stage": None,
        "error_code": None,
        "loaded_row_count": None,
        "silver_snapshot_id": silver_snapshot_id,
        "silver_delta_version": None,
        "copy_status": silver_config.COPY_PENDING,
        "candidate_row_count": expected_count,
        "schema_id": schema_id,
        "schema_hash": schema_hash,
    }
    upsert_load_history(spark, history)
    failed_stage = "STAGING_WRITE"
    try:
        (
            candidate.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(staging)
        )
        failed_stage = "STAGING_VALIDATION"
        staged = _scoped(spark.table(staging), file_id, batch_id)
        staged_count = staged.count()
        if staged_count != expected_count or not _run_ids(staged) <= {dq_run_id}:
            raise RuntimeError(
                f"Staging mismatch (candidate changed during load?): expected={expected_count}, "
                f"actual={staged_count}"
            )
        failed_stage = "PUBLISH"
        (
            spark.table(staging).write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .option("userMetadata", publish_token)
            .saveAsTable(silver_table)
        )
        history["copy_status"] = silver_config.COPY_COMPLETED
        failed_stage = "VERSION_ATTRIBUTION"
        delta_version = find_commit_version(spark, silver_table, publish_token)
        failed_stage = "PUBLISH_VALIDATION"
        # Count the rows of THAT version, not of the current table, so a later write cannot skew it.
        published = _scoped(read_at_version(spark, silver_table, delta_version), file_id, batch_id).count()
        if published != expected_count:
            raise RuntimeError(
                f"Published Silver row count mismatch: expected={expected_count}, actual={published}"
            )
        history.update({
            "run_status": "SUCCEEDED", "completed_at": utc_now(), "loaded_row_count": published,
            "silver_delta_version": delta_version,
        })
        upsert_load_history(spark, history)
        _drop_quietly(spark, staging)
        return {
            "status": "LOADED", "file_id": file_id, "dq_run_id": dq_run_id,
            "silver_table": silver_table, "loaded_row_count": published,
            "silver_snapshot_id": silver_snapshot_id, "silver_delta_version": delta_version,
        }
    except Exception as exc:
        _drop_quietly(spark, staging)
        print(f"[SILVER_LOAD] failed at {failed_stage}: {type(exc).__name__}: {exc}")
        if history["copy_status"] == silver_config.COPY_PENDING:
            history["copy_status"] = silver_config.COPY_FAILED  # the Silver write did not return
        history.update({
            "run_status": "FAILED", "completed_at": utc_now(),
            "failed_stage": failed_stage, "error_code": type(exc).__name__,
            "silver_delta_version": None,  # never expose a version of an attempt that did not succeed
        })
        try:
            upsert_load_history(spark, history)
        except Exception as history_exc:  # never hide the original failure
            print(f"[SILVER_LOAD] could not record FAILED history: {type(history_exc).__name__}: {history_exc}")
        raise


def run_silver_load(
    spark: Any, *, pipeline_run_id: str, batch_id: str, file_ids: list[str]
) -> list[dict[str, Any]]:
    """Load each file independently; raise SilverLoadError after all were attempted."""
    summary: list[dict[str, Any]] = []
    for file_id in file_ids:
        try:
            summary.append(load_file_to_silver(
                spark, pipeline_run_id=pipeline_run_id, batch_id=batch_id, file_id=file_id
            ))
        except Exception as exc:
            summary.append({
                "status": "FAILED", "file_id": file_id,
                "error": f"{type(exc).__name__}: {exc}",
            })
    if any(item["status"] == "FAILED" for item in summary):
        raise SilverLoadError(summary)
    return summary
