"""Spark execution for one file and source batch."""

from __future__ import annotations

import json
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from . import dq_config, semantic_dq
from .dq_identity import select_semantic_targets
from .technical_rules import select_rule_targets
from .spark_worker_functions import build_dq_worker_functions

FILE_ID_COLUMN = "__maps_meta_file_id"
BATCH_ID_COLUMN = "__maps_meta_batch_id"
DQ_RUN_ID_COLUMN = "__maps_dq_run_id"
# Persisted as a JSON array text (e.g. '["DQ_REPLACEMENT_CHARACTER"]', '[]' if clean):
# Fabric Delta tables do not support ARRAY columns.
DQ_WARNINGS_COLUMN = "__maps_dq_warning_codes"
_WARNINGS_ARRAY_COLUMN = "__dq_warning_array"
# Bronze reads CSV with FAILFAST, so a malformed file fails the whole Bronze load and never
# reaches DQ. A corrupt-record column therefore means Bronze changed to a permissive reader.
# DQ has no policy for those rows yet, so it refuses the input instead of treating them as valid.
UNSUPPORTED_CORRUPT_RECORD_COLUMNS = ("__maps_corrupt_record", "_corrupt_record")


def _quoted(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def ensure_no_corrupt_record_column(columns: list[str]) -> None:
    """Fail loudly if Bronze starts exposing parse-failure rows that DQ does not handle."""
    found = [name for name in UNSUPPORTED_CORRUPT_RECORD_COLUMNS if name in columns]
    if found:
        raise ValueError(
            f"Bronze exposes corrupt-record column(s) {found}, but parse-failure rows are not "
            "supported by DQ: Bronze must fail malformed CSV files (FAILFAST). Define a parse "
            "Quarantine policy before enabling a permissive Bronze reader."
        )


def prepare_candidate_rows(
    bronze_df: DataFrame,
    batch_id: str,
    file_id: str,
    schema_columns: list[dict[str, Any]],
    inference_rows: list[dict[str, Any]],
    dq_run_id: str,
    schema_id: str | None = None,
) -> tuple[DataFrame, dict[str, Any], list[dict[str, Any]], dict[str, Any]]:
    """Filter the file scope, cleanse deterministically, retain rows, and count rule flags.

    Columns with a CONFIRMED semantic type are checked on the raw value, cleansed
    where that check failed and rechecked with the same rule. The fourth return
    value holds per-column counts (``columns``) and per-row outcomes (``details``).

    Every scoped row is either published to the candidate table or excluded as all-blank; there is no
    parse Quarantine because malformed CSV never reaches DQ (see ``UNSUPPORTED_...``)."""
    for field, value in (("batch_id", batch_id), ("file_id", file_id), ("dq_run_id", dq_run_id)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{field} is required")
    ensure_no_corrupt_record_column(bronze_df.columns)
    missing_lineage = [name for name in (FILE_ID_COLUMN, BATCH_ID_COLUMN) if name not in bronze_df.columns]
    if missing_lineage:
        raise ValueError(f"Bronze lineage columns are missing: {missing_lineage}")

    schema_names = [str(column["column_name"]) for column in schema_columns]
    if not schema_names:
        raise ValueError("Schema Definition must contain at least one column")
    missing_columns = [name for name in schema_names if name not in bronze_df.columns]
    if missing_columns:
        raise ValueError(f"Schema columns are missing from Bronze: {missing_columns}")
    reserved_conflicts = [name for name in bronze_df.columns if name.startswith("__maps_dq_")]
    if reserved_conflicts:
        raise ValueError(f"Bronze columns use reserved DQ namespace: {reserved_conflicts}")
    scoped = bronze_df.filter(
        (F.col(_quoted(FILE_ID_COLUMN)) == file_id)
        & (F.col(_quoted(BATCH_ID_COLUMN)) == batch_id)
    )
    input_count = scoped.count()
    if input_count == 0:
        raise ValueError(f"No Bronze rows for file_id={file_id}, batch_id={batch_id}")

    valid_scoped = scoped

    cleansing_rules = dq_config.load_cleansing_rules()
    cleansing_ids = {row["cleansing_rule_id"] for row in cleansing_rules}
    technical_cleansing = {"CLN_NORMALIZE_NEWLINES", "CLN_TRIM_BOUNDARY_WHITESPACE"}
    semantic_cleansing = {"CLN_SEMANTIC_PHONE_FORMAT", "CLN_SEMANTIC_DATE_FORMAT"}
    if cleansing_ids != technical_cleansing | semantic_cleansing:
        raise ValueError(f"Unsupported cleansing catalog entries: {sorted(cleansing_ids)}")
    for row in cleansing_rules:
        expected = (
            "ALL_SCHEMA_COLUMNS" if row["cleansing_rule_id"] in technical_cleansing
            else "SEMANTIC_TYPE"
        )
        if json.loads(row["target_selector_json"]).get("type") != expected:
            raise ValueError(f"{row['cleansing_rule_id']} must select {expected}")
    technical_rules = dq_config.load_technical_rules()
    rule_ids = {row["rule_id"] for row in technical_rules}
    supported_rule_ids = {
        "DQ_INFERRED_TYPE_FORMAT",
        "DQ_REPLACEMENT_CHARACTER",
        "DQ_UNEXPECTED_CONTROL_CHARACTER",
        "DQ_SEMANTIC_EMAIL_FORMAT",
        "DQ_SEMANTIC_PHONE_FORMAT",
        "DQ_SEMANTIC_BIRTH_DATE",
    }
    if not rule_ids or rule_ids - supported_rule_ids:
        raise ValueError(f"Unsupported technical DQ catalog entries: {sorted(rule_ids - supported_rule_ids)}")
    selectors = {
        row["rule_id"]: json.loads(row["target_selector_json"])
        for row in technical_rules
    }
    format_selector = selectors.get("DQ_INFERRED_TYPE_FORMAT", {})
    if "DQ_INFERRED_TYPE_FORMAT" in rule_ids:
        if format_selector.get("type") != "INFERRED_TYPE":
            raise ValueError("DQ_INFERRED_TYPE_FORMAT must select INFERRED_TYPE columns")
        targets = select_rule_targets(
            schema_columns,
            inference_rows,
            allowed_types={str(value).upper() for value in format_selector.get("types", [])},
            allowed_statuses={str(value).upper() for value in format_selector.get("statuses", [])},
        )
    else:
        targets = {}
    for rule_id in ("DQ_REPLACEMENT_CHARACTER", "DQ_UNEXPECTED_CONTROL_CHARACTER"):
        if rule_id in rule_ids and selectors[rule_id].get("type") != "ALL_SCHEMA_COLUMNS":
            raise ValueError(f"{rule_id} must select ALL_SCHEMA_COLUMNS")

    semantic_targets = select_semantic_targets(schema_columns, inference_rows, schema_id)
    for target in semantic_targets:
        # The standard phone format has hyphens, so a numeric inferred type no longer applies.
        if target["semantic_type"] == "PHONE":
            targets.pop(target["column_name"], None)

    cleanse_for_worker, issues_for_worker = build_dq_worker_functions(rule_ids)
    cleanse_udf = F.udf(cleanse_for_worker, StringType())
    issues_udf = F.udf(
        issues_for_worker,
        ArrayType(StringType(), containsNull=False),
    )
    result = semantic_dq.keep_raw_values(valid_scoped, semantic_targets)
    for name in schema_names:
        result = result.withColumn(name, cleanse_udf(F.col(_quoted(name))))
    result = semantic_dq.apply_rules(result, semantic_targets)

    warning_arrays = []
    for name in schema_names:
        inferred = targets.get(name)
        issue_name = f"__dq_issues_{len(warning_arrays)}"
        while issue_name in result.columns:
            issue_name += "_internal"
        result = result.withColumn(
            issue_name,
            issues_udf(F.col(_quoted(name)), F.lit(inferred)),
        )
        warning_arrays.append(issue_name)
    warning_expr = F.array().cast("array<string>")
    for name in warning_arrays:
        warning_expr = F.array_union(warning_expr, F.col(_quoted(name)))
    for index, target in enumerate(semantic_targets):
        warning_expr = F.array_union(
            warning_expr, semantic_dq.final_failure_codes(index, target)
        )
    # Keep a transient ARRAY for rule aggregation; only its JSON text is persisted.
    result = result.withColumn(_WARNINGS_ARRAY_COLUMN, warning_expr)
    result = result.withColumn(DQ_RUN_ID_COLUMN, F.lit(dq_run_id))

    # Blank logical rows have no usable cell values and are excluded by pipeline control.
    nonblank = None
    for name in schema_names:
        current = F.col(_quoted(name)).isNotNull() & (F.length(F.trim(F.col(_quoted(name)))) > 0)
        nonblank = current if nonblank is None else (nonblank | current)
    blank_df = result.filter(~nonblank)
    blank_count = blank_df.count()
    candidate_df = result.filter(nonblank)
    candidate_count = candidate_df.count()

    summaries: list[dict[str, Any]] = []
    for rule in technical_rules:
        rule_id = rule["rule_id"]
        issue_count = (
            candidate_df
            .filter(F.array_contains(F.col(_WARNINGS_ARRAY_COLUMN), rule_id))
            .count()
        )
        if issue_count:
            summaries.append({
                "rule_id": rule_id,
                "rule_set_version": dq_config.RULE_SET_VERSION,
                "affected_row_count": issue_count,
                "evaluated_row_count": candidate_count,
                "warning_rate": issue_count / candidate_count if candidate_count else 0.0,
            })
    semantic = {
        "columns": semantic_dq.column_results(candidate_df, semantic_targets),
        "details": semantic_dq.row_details(candidate_df, semantic_targets),
    }
    candidate_df = candidate_df.withColumn(
        DQ_WARNINGS_COLUMN, F.to_json(F.col(_WARNINGS_ARRAY_COLUMN))
    )
    for name in [*warning_arrays, _WARNINGS_ARRAY_COLUMN, *semantic_dq.temp_columns(candidate_df)]:
        candidate_df = candidate_df.drop(name)

    counts = {
        "input_row_count": input_count,
        "candidate_row_count": candidate_count,
        "excluded_blank_row_count": blank_count,
    }
    if input_count != candidate_count + blank_count:
        raise RuntimeError(f"DQ row conservation failed: {counts}")
    return candidate_df, counts, summaries, semantic


def candidate_table_name(file_id: str) -> str:
    if not file_id or not all(char.isalnum() or char in "-_" for char in file_id):
        raise ValueError("file_id contains unsupported characters")
    return dq_config.CANDIDATE_TABLE_PREFIX + file_id.replace("-", "")
