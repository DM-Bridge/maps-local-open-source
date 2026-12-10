"""Gold Target Validation 설정 - Microsoft Fabric Lakehouse 테이블 경로."""

META_LAKEHOUSE = "LH_MAPS_META"
GOLD_LAKEHOUSE = "LH_MAPS_GOLD"
META_SCHEMA = "dbo"
GOLD_SCHEMA = "gold"
GOLD_QUARANTINE_SCHEMA = "quarantine"
GOLD_CANDIDATE_SCHEMA = "candidate"

TARGET_MODEL_TABLE = f"{META_LAKEHOUSE}.{META_SCHEMA}.target_model"
MIGRATION_TRACE_TABLE = f"{META_LAKEHOUSE}.{META_SCHEMA}.migration_trace"


def gold_table(target_table: str) -> str:
    return f"{GOLD_LAKEHOUSE}.{GOLD_SCHEMA}.{target_table.lower()}"


def quarantine_table(target_table: str) -> str:
    return f"{GOLD_LAKEHOUSE}.{GOLD_QUARANTINE_SCHEMA}.{target_table.lower()}"


def gold_candidate_table(target_table: str) -> str:
    """Mapping Execution이 저장한 후보 테이블."""
    return f"{GOLD_LAKEHOUSE}.{GOLD_CANDIDATE_SCHEMA}.{target_table.lower()}"


BUSINESS_RULES = {
    "COUNSEL": [
        {"rule_id": "VR-COUNSEL-022", "type": "ORDER", "columns": ["STRT_DTM", "END_DTM"],
         "description": "STRT_DTM ≤ END_DTM (둘 중 하나가 NULL이면 검사하지 않음)"},
    ],
}

PK_DEDUP_RULES = {
    "COUNSEL": {
        "pk_column": "CNSL_ID",
        "applies_to_source": "outbound",
        "order_by": "_source_record_key",
        "suffix_format": "-DUP{n}",
        "rule_id": "VR-COUNSEL-CNSL_ID-DEDUP",
    },
}
