"""Shared MAPS table and column configuration.

# 2026-12-10(목) 로컬 Hive 메타스토어가 3파트 이름을 지원하지 않아 레이크하우스와 스키마를 "__"로 이은 2파트 이름으로 수정
Notebook default Lakehouse: LH_MAPS_Bronze. Schema metadata is stored in LH_MAPS_META__schema_registry.
Cross-Lakehouse table names use the three-part Lakehouse.schema.table form.
"""

META_LAKEHOUSE_NAME = "LH_MAPS_META"
BRONZE_LAKEHOUSE_NAME = "LH_MAPS_Bronze"
BRONZE_SCHEMA = "dbo"
SILVER_LAKEHOUSE_NAME = "LH_MAPS_SILVER"

BRONZE_TABLE_PREFIX = "bronze_file_"
BRONZE_FILE_ID_COLUMN = "__maps_meta_file_id"
BRONZE_BATCH_ID_COLUMN = "__maps_meta_batch_id"
SYSTEM_COLUMN_PREFIX = "__maps_meta_"

SCHEMA_REGISTRY_SCHEMA = "schema_registry"
SCHEMA_DEFINITION_TABLE = f"{META_LAKEHOUSE_NAME}__{SCHEMA_REGISTRY_SCHEMA}.schema_definition"
FILE_SCHEMA_MAPPING_TABLE = f"{META_LAKEHOUSE_NAME}__{SCHEMA_REGISTRY_SCHEMA}.file_schema_mapping"
FILE_TYPE_INFERENCE_TABLE = f"{META_LAKEHOUSE_NAME}__{SCHEMA_REGISTRY_SCHEMA}.file_type_inference"
CANONICAL_TABLE = f"{SILVER_LAKEHOUSE_NAME}__dbo.canonical_staging"

META_WORKSPACE_ID = "61328685-0422-4aff-b239-d862b0549a96"
META_LAKEHOUSE_ID = "345ebe9b-03e0-43bb-9bf6-268314fd704d"
FILE_SCHEMA_JSON_BASE_PATH = (
    f"abfss://{META_WORKSPACE_ID}@onelake.dfs.fabric.microsoft.com/"
    f"{META_LAKEHOUSE_ID}/Files/schemas"
)
