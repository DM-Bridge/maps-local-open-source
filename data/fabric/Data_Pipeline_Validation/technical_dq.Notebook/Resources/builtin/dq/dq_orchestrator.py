"""Per-file DQ orchestration, output validation, candidate publication, and run tracking.

DQ never creates or updates Silver. Passing rows go to ``LH_MAPS_SILVER__candidate``;
the separate ``silver_load`` notebook promotes them to Silver on demand."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from pyspark.sql import functions as F

from . import dq_config
from .dq_repository import (
    save_rule_results,
    save_semantic_details,
    save_semantic_results,
    upsert_run_history,
)
from .dq_runner import (
    BATCH_ID_COLUMN,
    FILE_ID_COLUMN,
    ensure_no_corrupt_record_column,
    candidate_table_name,
    prepare_candidate_rows,
)


def ensure_candidate_schema(spark: Any) -> None:
    """Create the candidate schema in the Silver Lakehouse if it does not exist yet."""
    lakehouse, schema = dq_config.CANDIDATE_LAKEHOUSE_NAME, dq_config.CANDIDATE_SCHEMA
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {lakehouse}__{schema}")


def run_file_dq(
    *,
    spark: Any,
    bronze_df: Any,
    pipeline_run_id: str,
    dq_run_id: str,
    attempt_no: int,
    file_id: str,
    batch_id: str,
    schema_id: str,
    schema_columns: list[dict[str, Any]],
    inference_rows: list[dict[str, Any]],
    run_kind: str = "INITIAL",
) -> dict[str, Any]:
    """Process one Bronze file/batch scope and publish its passing rows to candidate.

    A retry resumes the same ``dq_run_id`` with a larger ``attempt_no``. A rule or
    cleansing change is a new logical run and should receive a new ``dq_run_id``.
    """
    required = {
        "pipeline_run_id": pipeline_run_id,
        "dq_run_id": dq_run_id,
        "file_id": file_id,
        "batch_id": batch_id,
        "schema_id": schema_id,
    }
    missing = [name for name, value in required.items() if not isinstance(value, str) or not value.strip()]
    if missing:
        raise ValueError(f"Required DQ identifiers are missing: {missing}")
    try:
        canonical_dq_run_id = str(UUID(dq_run_id))
    except ValueError as exc:
        raise ValueError("dq_run_id must be a UUID") from exc
    if canonical_dq_run_id != dq_run_id.lower():
        raise ValueError("dq_run_id must use canonical UUID formatting")
    if isinstance(attempt_no, bool) or not isinstance(attempt_no, int) or attempt_no < 1:
        raise ValueError("attempt_no must be a positive integer")
    if run_kind not in {"INITIAL", "RETRY", "REPROCESS"}:
        raise ValueError("run_kind must be INITIAL, RETRY, or REPROCESS")

    started_at = datetime.now(timezone.utc).replace(tzinfo=None)
    history = {
        "pipeline_run_id": pipeline_run_id,
        "dq_run_id": dq_run_id,
        "attempt_no": attempt_no,
        "file_id": file_id,
        "source_batch_id": batch_id,
        "schema_id": schema_id,
        "rule_set_version": dq_config.RULE_SET_VERSION,
        "cleansing_set_version": dq_config.CLEANSING_SET_VERSION,
        "run_kind": run_kind,
        "run_status": "RUNNING",
        "started_at": started_at,
        "completed_at": None,
        "failed_stage": None,
        "error_code": None,
        "publish_status": "NOT_PUBLISHED",
    }
    upsert_run_history(spark, history)
    failed_stage = "DQ_INPUT_VALIDATION"
    table_name = candidate_table_name(file_id)
    candidate_prefix = f"{dq_config.CANDIDATE_LAKEHOUSE_NAME}__{dq_config.CANDIDATE_SCHEMA}"
    table_identifier = f"{candidate_prefix}.{table_name}"
    staging_identifier = (
        f"{candidate_prefix}.{table_name}__staging_"
        f"{dq_run_id.replace('-', '')}_{attempt_no}"
    )
    try:
        ensure_no_corrupt_record_column(list(bronze_df.columns))
        failed_stage = "TECHNICAL_DQ"
        candidate_df, counts, summaries, semantic = prepare_candidate_rows(
            bronze_df=bronze_df,
            batch_id=batch_id,
            file_id=file_id,
            schema_columns=schema_columns,
            inference_rows=inference_rows,
            dq_run_id=dq_run_id,
            schema_id=schema_id,
        )
        failed_stage = "CANDIDATE_WRITE"
        ensure_candidate_schema(spark)
        (
            candidate_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(staging_identifier)
        )
        failed_stage = "OUTPUT_VALIDATION"
        staged = spark.table(staging_identifier).filter(
            (F.col(FILE_ID_COLUMN) == file_id) & (F.col(BATCH_ID_COLUMN) == batch_id)
        )
        actual_candidate_count = staged.count()
        expected_candidate_count = counts["candidate_row_count"]
        if actual_candidate_count != expected_candidate_count:
            raise RuntimeError(
                "Candidate row count mismatch: "
                f"expected={expected_candidate_count}, actual={actual_candidate_count}"
            )
        if counts["input_row_count"] != actual_candidate_count + counts["excluded_blank_row_count"]:
            raise RuntimeError(f"DQ row conservation failed after write: {counts}")
        failed_stage = "RULE_RESULT_SAVE"
        save_rule_results(
            spark,
            summaries,
            dq_run_id=dq_run_id,
            attempt_no=attempt_no,
            file_id=file_id,
            batch_id=batch_id,
        )
        failed_stage = "SEMANTIC_RESULT_SAVE"
        identifiers = {
            "dq_run_id": dq_run_id, "attempt_no": attempt_no,
            "file_id": file_id, "batch_id": batch_id,
        }
        save_semantic_results(spark, semantic["columns"], **identifiers)
        save_semantic_details(spark, semantic["details"], **identifiers)
        failed_stage = "PUBLISH"
        (
            spark.table(staging_identifier).write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table_identifier)
        )
        published_count = spark.table(table_identifier).filter(
            (F.col(FILE_ID_COLUMN) == file_id) & (F.col(BATCH_ID_COLUMN) == batch_id)
        ).count()
        if published_count != expected_candidate_count:
            raise RuntimeError(
                "Published candidate row count mismatch: "
                f"expected={expected_candidate_count}, actual={published_count}"
            )
        history.update({
            "run_status": "SUCCEEDED",
            "completed_at": datetime.now(timezone.utc).replace(tzinfo=None),
            "publish_status": dq_config.CANDIDATE_PUBLISHED,
        })
        upsert_run_history(spark, history)
        spark.sql(f"DROP TABLE IF EXISTS {staging_identifier}")
        return {
            "table_name": table_identifier,
            "counts": counts,
            "rule_results": summaries,
            "semantic_results": semantic["columns"],
        }
    except Exception as exc:
        try:
            spark.sql(f"DROP TABLE IF EXISTS {staging_identifier}")
        except Exception as cleanup_exc:
            print(f"[DQ] staging cleanup failed: {type(cleanup_exc).__name__}")
        print(f"[DQ] failed at {failed_stage}: {type(exc).__name__}")
        history.update({
            "run_status": "FAILED",
            "completed_at": datetime.now(timezone.utc).replace(tzinfo=None),
            "failed_stage": failed_stage,
            "error_code": type(exc).__name__,
            "publish_status": "NOT_PUBLISHED",
        })
        try:
            upsert_run_history(spark, history)
        except Exception as history_exc:
            # Never let a tracking failure hide the original DQ failure.
            print(f"[DQ] could not record FAILED run history: {type(history_exc).__name__}")
        raise
