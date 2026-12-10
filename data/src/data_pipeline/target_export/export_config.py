"""Result table, statuses, error codes and object keys of the Target export.

The result table name is PROVISIONAL, like the other META tables in ``mapping_run.mapping_config``.
"""

# One row per (Gold load run, Target table). The web reads it by ``gold_load_run_id``.
# 2026-12-10(목) 로컬 Hive 메타스토어가 3파트 이름을 지원하지 않아 레이크하우스와 스키마를 "__"로 이은 2파트 이름으로 수정
TARGET_EXPORT_TABLE = "LH_MAPS_META__mapping.target_export"

# --- Target status (``target_export.status``). Only AVAILABLE has a downloadable file. ---
STATUS_PENDING = "PENDING"  # listed, not written yet
STATUS_EXPORTING = "EXPORTING"  # being written; an interrupted export stays here
STATUS_AVAILABLE = "AVAILABLE"
STATUS_NO_ROWS = "NO_ROWS"  # the load put no row into this Target: no file
STATUS_GOLD_LOAD_FAILED = "GOLD_LOAD_FAILED"  # nothing of this Gold load run may be exported
STATUS_EXPORT_FAILED = "EXPORT_FAILED"  # Gold is loaded; run the export again
DONE_STATUSES = (STATUS_AVAILABLE, STATUS_NO_ROWS)

# --- Export summary status (notebook exit value) ---
RESULT_EXPORTED = "EXPORTED"
RESULT_NOTHING_TO_EXPORT = "NOTHING_TO_EXPORT"
RESULT_PARTIALLY_FAILED = "PARTIALLY_FAILED"
RESULT_FAILED = "FAILED"
RESULT_GOLD_LOAD_FAILED = "GOLD_LOAD_FAILED"

# --- Rejections: raised before anything is recorded ---
REQUEST_INVALID = "EXPORT_REQUEST_INVALID"
GOLD_RUN_NOT_FOUND = "EXPORT_GOLD_RUN_NOT_FOUND"
GOLD_RUN_NOT_FINISHED = "EXPORT_GOLD_RUN_NOT_FINISHED"
BATCH_MISMATCH = "EXPORT_BATCH_MISMATCH"
CUSTOMER_UNVERIFIED = "EXPORT_CUSTOMER_UNVERIFIED"
GOLD_RUN_INCONSISTENT = "EXPORT_GOLD_RUN_INCONSISTENT"

# --- Target failures: recorded in the Target's row ---
GOLD_LOAD_NOT_COMPLETED = "EXPORT_GOLD_LOAD_NOT_COMPLETED"
ROWS_MISMATCH = "EXPORT_ROWS_MISMATCH"
WRITE_FAILED = "EXPORT_WRITE_FAILED"
INCOMPLETE = "EXPORT_INCOMPLETE"  # the notebook's failure after the results were recorded

EXPORT_FOLDER = "exports"
STAGING_FOLDER = "_staging"


def project_key(customer_id: str, batch_id: str) -> str:
    """The delivery folder convention (``DeliveryScope.object_keys``), relative to the OneLake root."""
    return f"customers/{customer_id}/projects/{batch_id}"


def release_package_key(customer_id: str, batch_id: str, release_id: str, sha256: str) -> str:
    return f"{project_key(customer_id, batch_id)}/mapping_release/{release_id}/{sha256}.json"


def export_folder_key(customer_id: str, batch_id: str, gold_load_run_id: str) -> str:
    return f"{project_key(customer_id, batch_id)}/{EXPORT_FOLDER}/{gold_load_run_id}"


def file_name(target_table: str) -> str:
    return f"{target_table}.csv"
