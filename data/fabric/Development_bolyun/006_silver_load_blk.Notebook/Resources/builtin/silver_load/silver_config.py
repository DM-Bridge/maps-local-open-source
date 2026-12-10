"""Table locations and column names shared by the candidate reader and Silver writer.

The candidate names must match ``dq.dq_config`` (the writer side); a unit test enforces it.
Notebook built-in resources are separate top-level packages, so this module deliberately
does not import from ``dq``.
"""

CANDIDATE_LAKEHOUSE_NAME = "LH_MAPS_SILVER"
CANDIDATE_SCHEMA = "candidate"
CANDIDATE_TABLE_PREFIX = "candidate_file_"
CANDIDATE_PUBLISHED = "CANDIDATE_PUBLISHED"
# Shared table of rows DQ excluded from candidate; read only to verify the exclusion.
# 2026-12-10(목) 로컬 Hive 메타스토어가 3파트 이름을 지원하지 않아 레이크하우스와 스키마를 "__"로 이은 2파트 이름으로 수정
QUARANTINE_TABLE = f"{CANDIDATE_LAKEHOUSE_NAME}__quarantine.dq_quarantine"

SILVER_LAKEHOUSE_NAME = "LH_MAPS_SILVER"
SILVER_SCHEMA = "dbo"
SILVER_TABLE_PREFIX = "silver_file_"

DQ_RUN_HISTORY_TABLE = "LH_MAPS_META__dbo.dq_run_history"
SILVER_LOAD_HISTORY_TABLE = "LH_MAPS_META__dbo.silver_load_history"
FILE_SCHEMA_MAPPING_TABLE = "LH_MAPS_META__schema_registry.file_schema_mapping"

# silver_load_history.copy_status vocabulary (Candidate -> Silver copy). Only COMPLETED is mappable.
COPY_PENDING = "PENDING"          # attempt RUNNING: the Silver write has not returned yet
COPY_COMPLETED = "COMPLETED"      # the Silver write returned (see run_status for the final outcome)
COPY_FAILED = "FAILED"            # the Silver write did not complete
COPY_NOT_REQUIRED = "NOT_REQUIRED"  # no copy was performed; NOT a publication and NOT DQ success

FILE_ID_COLUMN = "__maps_meta_file_id"
BATCH_ID_COLUMN = "__maps_meta_batch_id"
DQ_RUN_ID_COLUMN = "__maps_dq_run_id"
RECORD_ID_COLUMN = "__maps_meta_record_id"


def _table_suffix(file_id: str) -> str:
    if not file_id or not all(char.isalnum() or char in "-_" for char in file_id):
        raise ValueError("file_id contains unsupported characters")
    return file_id.replace("-", "")


def candidate_table_identifier(file_id: str) -> str:
    return (
        f"{CANDIDATE_LAKEHOUSE_NAME}__{CANDIDATE_SCHEMA}."
        f"{CANDIDATE_TABLE_PREFIX}{_table_suffix(file_id)}"
    )


def silver_table_identifier(file_id: str) -> str:
    return (
        f"{SILVER_LAKEHOUSE_NAME}__{SILVER_SCHEMA}."
        f"{SILVER_TABLE_PREFIX}{_table_suffix(file_id)}"
    )
