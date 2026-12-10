"""Versions, stage names and table locations for the post-mapping transformation engine.

Every physical table location below is PROVISIONAL. The design documents leave META/Gold
table names, namespaces and retention to the platform owners; nothing here may be read as an
agreed contract. Change the constants (and ``docs/mapping-run.md``) once the owners decide.
Cloud paths, ACLs and deployment are deliberately not configured in this module.
"""

ENGINE_VERSION = "0.1.0"
TRANSFORM_REGISTRY_VERSION = "0.1.0"
SUPPORTED_PLAN_SCHEMA_VERSIONS = ("1.0", "1.1")
RELEASE_PACKAGE_TYPE = "mapping_release_package"

# --- Existing upstream tables (read-only; defined by the DQ / Silver modules) ---
# 2026-12-10(목) 로컬 Hive 메타스토어가 3파트 이름을 지원하지 않아 레이크하우스와 스키마를 "__"로 이은 2파트 이름으로 수정
DQ_RUN_HISTORY_TABLE = "LH_MAPS_META__dbo.dq_run_history"
SILVER_LOAD_HISTORY_TABLE = "LH_MAPS_META__dbo.silver_load_history"
FILE_SCHEMA_MAPPING_TABLE = "LH_MAPS_META__schema_registry.file_schema_mapping"
SCHEMA_DEFINITION_TABLE = "LH_MAPS_META__schema_registry.schema_definition"
FILE_TYPE_INFERENCE_TABLE = "LH_MAPS_META__schema_registry.file_type_inference"
SILVER_LAKEHOUSE_NAME = "LH_MAPS_SILVER"
SILVER_SCHEMA = "dbo"
SILVER_TABLE_PREFIX = "silver_file_"

# --- Provisional META Delta tables written by this engine ---
MAPPING_RUN_TABLE = "LH_MAPS_META__mapping.mapping_run"
MAPPING_STAGE_EVENT_TABLE = "LH_MAPS_META__mapping.mapping_run_stage_event"
MAPPING_ROW_ISSUE_TABLE = "LH_MAPS_META__mapping.mapping_row_issue"

GOLD_LOAD_RUN_TABLE = "LH_MAPS_META__mapping.gold_load_run"  # one row per Gold load attempt

# --- Provisional Gold tables ---
GOLD_LAKEHOUSE_NAME = "LH_MAPS_GOLD"
GOLD_TARGET_SCHEMA = "dbo"  # created by the Gold load from the approved release when missing
# Candidate rows written by the mapping run. The ``mapping_`` prefix keeps these apart from the
# legacy ``candidate.{target}`` tables of the Baseline mapping notebooks (different columns).
GOLD_CANDIDATE_SCHEMA = "candidate"
GOLD_CANDIDATE_TABLE_PREFIX = "mapping_"
GOLD_QUARANTINE_TABLE = "LH_MAPS_GOLD__quarantine.mapping_quarantine"
GOLD_LINEAGE_TABLE = "LH_MAPS_GOLD__dbo.gold_record_lineage"

# Technical columns of every candidate table. Target columns sit beside them under their own names.
CANDIDATE_METADATA_COLUMNS = (
    "mapping_run_id", "idempotency_key", "target_table", "source_record_id", "disposition",
    "mapping_release_id", "target_model_revision", "package_sha256", "file_id", "batch_id",
    "silver_snapshot_id", "created_at",
)
CANDIDATE_PASSED = "PASSED"

# --- Reserved technical columns (Silver) ---
SYSTEM_COLUMN_PREFIX = "__maps_"
RECORD_ID_COLUMN = "__maps_meta_record_id"  # NOT present in develop Silver yet; see docs
FILE_ID_COLUMN = "__maps_meta_file_id"
BATCH_ID_COLUMN = "__maps_meta_batch_id"
DQ_RUN_ID_COLUMN = "__maps_dq_run_id"

# --- Stage names (design 10.2, plus INTAKE for run preparation) ---
STAGE_INTAKE = "INTAKE"
STAGE_GATE = "GATE"
STAGE_LOAD_RELEASE = "LOAD_RELEASE"
STAGE_BIND = "BIND"
STAGE_PLAN_VALIDATE = "PLAN_VALIDATE"
STAGE_TRANSFORM = "TRANSFORM"
STAGE_TARGET_VALIDATE = "TARGET_VALIDATE"
STAGE_CANDIDATE_WRITE = "CANDIDATE_WRITE"
STAGE_QUARANTINE_WRITE = "QUARANTINE_WRITE"
STAGE_RECONCILE = "RECONCILE"
# Gold load run (separate notebook); same stage event table.
STAGE_GOLD_LOAD_GATE = "GOLD_LOAD_GATE"
STAGE_GOLD_WRITE = "GOLD_WRITE"
STAGE_LINEAGE_WRITE = "LINEAGE_WRITE"
STAGE_GOLD_ROLLBACK = "GOLD_ROLLBACK"

EVENT_STARTED = "STARTED"
EVENT_SUCCEEDED = "SUCCEEDED"
EVENT_FAILED = "FAILED"

# --- Run status (design 10.1) ---
STATUS_QUEUED = "QUEUED"
STATUS_RUNNING = "RUNNING"
STATUS_FAILED = "FAILED"
# Mapping run finished: candidate and Quarantine rows are stored and reconciled. Gold is NOT loaded.
STATUS_CANDIDATE_READY = "CANDIDATE_READY"
STATUS_CANDIDATE_READY_WITH_QUARANTINE = "CANDIDATE_READY_WITH_QUARANTINE"
LOADABLE_STATUSES = (STATUS_CANDIDATE_READY, STATUS_CANDIDATE_READY_WITH_QUARANTINE)
# Written by the earlier engine, which loaded Gold inside the mapping run. Never written now; kept
# so a re-sent request of such a run is not executed again. Such runs have no candidate rows.
STATUS_SUCCEEDED = "SUCCEEDED"
STATUS_COMPLETED_WITH_QUARANTINE = "COMPLETED_WITH_QUARANTINE"
COMPLETED_STATUSES = LOADABLE_STATUSES + (STATUS_SUCCEEDED, STATUS_COMPLETED_WITH_QUARANTINE)

# --- Gold load run status ---
STATUS_GOLD_LOADED = "GOLD_LOADED"
STATUS_NOTHING_TO_LOAD = "NOTHING_TO_LOAD"  # the mapping run has zero candidate rows
GOLD_LOAD_COMPLETED_STATUSES = (STATUS_GOLD_LOADED, STATUS_NOTHING_TO_LOAD)
STATUS_ROLLBACK_REQUIRED = "ROLLBACK_REQUIRED"  # Gold may hold part of the load; see gold-load.md

TARGET_LOADED = "LOADED"
TARGET_ROLLED_BACK = "ROLLED_BACK"
TARGET_NO_ROWS = "NO_CANDIDATE_ROWS"

# Rollback journal of one Gold load attempt (``gold_load_run.details_json.rollback``).
ROLLBACK_PENDING = "PENDING"  # Gold writes may have happened and are not yet committed
ROLLBACK_DONE = "ROLLED_BACK"
ROLLBACK_NOT_NEEDED = "COMMITTED"
# Delta operations that rewrite files without changing rows; a rollback may undo them.
MAINTENANCE_OPERATIONS = ("OPTIMIZE", "VACUUM START", "VACUUM END")

EXECUTION_MODE_PRODUCTION = "PRODUCTION"
EXECUTION_MODE_DEV_FIXTURE = "DEV_FIXTURE"

DISPOSITION_QUARANTINED = "QUARANTINED"
DISPOSITION_WARNED = "WARNED"


def silver_table_identifier(file_id: str) -> str:
    """Same naming as ``silver_load.silver_config`` (kept local: resources are separate packages)."""
    if not file_id or not all(char.isalnum() or char in "-_" for char in file_id):
        raise ValueError("file_id contains unsupported characters")
    return f"{SILVER_LAKEHOUSE_NAME}__{SILVER_SCHEMA}.{SILVER_TABLE_PREFIX}{file_id.replace('-', '')}"


def gold_target_table_identifier(target_table: str) -> str:
    _check_target_name(target_table)
    return f"{GOLD_LAKEHOUSE_NAME}__{GOLD_TARGET_SCHEMA}.{target_table}"


def gold_candidate_table_identifier(target_table: str) -> str:
    _check_target_name(target_table)
    return f"{GOLD_LAKEHOUSE_NAME}__{GOLD_CANDIDATE_SCHEMA}.{GOLD_CANDIDATE_TABLE_PREFIX}{target_table}"


def _check_target_name(target_table: str) -> None:
    if not target_table or not all(char.isalnum() or char == "_" for char in target_table):
        raise ValueError("target table name contains unsupported characters")
