# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "fad801d9-a180-4679-b139-c0aa4ab7c2be",
# META       "default_lakehouse_name": "LH_MAPS_Bronze",
# META       "default_lakehouse_workspace_id": "61328685-0422-4aff-b239-d862b0549a96",
# META       "known_lakehouses": [
# META         {
# META           "id": "345ebe9b-03e0-43bb-9bf6-268314fd704d"
# META         },
# META         {
# META           "id": "fad801d9-a180-4679-b139-c0aa4ab7c2be"
# META         },
# META         {
# META           "id": "13aa296e-a9c1-44e4-89ac-c6bf359e1f82"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# Cell 1. Parameters

# PARAMETERS CELL ********************

file_id = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 2. Built-in Resources 및 Import

# CELL ********************

import os
import sys
from pyspark.sql import functions as F

resource_base = notebookutils.nbResPath
if callable(resource_base):
    resource_base = resource_base()

builtin_resource_root = os.path.join(resource_base, "builtin")
required_resources = [
    "common/config.py",
    "common/logging_utils.py",
    "schema_management/schema_hasher.py",
    "schema_management/schema_repository.py",
    "schema_management/file_schema_repository.py",
    "canonical_loading/canonical_transformer.py",
    "canonical_loading/canonical_writer.py",
]
missing_resources = [
    path for path in required_resources
    if not os.path.isfile(os.path.join(builtin_resource_root, path))
]
if missing_resources:
    raise FileNotFoundError(
        "Canonical Loading Built-in Resources가 누락되었습니다: "
        + ", ".join(missing_resources)
    )

if builtin_resource_root in sys.path:
    sys.path.remove(builtin_resource_root)
sys.path.insert(0, builtin_resource_root)

from common.config import (
    BRONZE_TABLE_PREFIX,
    BRONZE_LAKEHOUSE_NAME,
    BRONZE_SCHEMA,
    BRONZE_FILE_ID_COLUMN,
    CANONICAL_TABLE,
)
from common.logging_utils import log_info, log_step
from schema_management.file_schema_repository import get_schema_id_by_file
from schema_management.schema_repository import get_schema_definition
from canonical_loading.canonical_transformer import transform_to_canonical
from canonical_loading.canonical_writer import write_canonical

print(f"MAPS Canonical Loading Built-in Resources loaded: {builtin_resource_root}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 3. Parameter 검증

# CELL ********************

log_step("Parameter Validation")
if not file_id or not file_id.strip():
    raise ValueError("file_id 파라미터가 필요합니다.")
file_id = file_id.strip()
log_info(f"Target file_id: {file_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 4. File-Schema Mapping 조회

# CELL ********************

log_step("File-Schema Mapping 조회")
schema_id = get_schema_id_by_file(spark=spark, file_id=file_id)
if not schema_id:
    raise ValueError(f"Schema ID를 조회할 수 없습니다: {file_id}")
log_info(f"Schema ID: {schema_id}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 5. Schema Definition 조회

# CELL ********************

log_step("Schema Definition 조회")
schema_definition = get_schema_definition(spark=spark, schema_id=schema_id)
if not schema_definition:
    raise ValueError(f"Schema Definition이 없습니다: {schema_id}")
log_info(f"Schema Columns: {len(schema_definition)}")
display(spark.createDataFrame(schema_definition))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 6. Bronze 데이터 조회

# CELL ********************

log_step("Bronze 데이터 조회")
bronze_table_name = BRONZE_TABLE_PREFIX + file_id.replace("-", "")
bronze_table_identifier = f"`{BRONZE_LAKEHOUSE_NAME}__{BRONZE_SCHEMA}`.`{bronze_table_name}`"

if not spark.catalog.tableExists(bronze_table_identifier):
    raise ValueError(f"Bronze Table을 찾을 수 없습니다: {bronze_table_identifier}")

bronze_df = spark.table(bronze_table_identifier).filter(
    F.col(BRONZE_FILE_ID_COLUMN) == file_id
)
if bronze_df.limit(1).count() == 0:
    raise ValueError(f"Bronze 데이터가 없습니다: {file_id}")
log_info(f"Bronze Table: {bronze_table_identifier}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 7. Canonical 변환

# CELL ********************

log_step("Canonical 변환")
canonical_df = transform_to_canonical(
    bronze_df=bronze_df,
    schema_definition=schema_definition,
)
log_info(f"Canonical Columns: {canonical_df.columns}")
log_info(f"Canonical Column Count: {len(canonical_df.columns)}")
display(canonical_df.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 8. Canonical 적재

# CELL ********************

log_step("Canonical Overwrite")
canonical_table_name = write_canonical(
    canonical_df=canonical_df,
    table_name=CANONICAL_TABLE,
)
log_info(f"Canonical Table: {canonical_table_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 9. 적재 결과 검증

# CELL ********************

log_step("Canonical 적재 검증")
result_df = spark.table(CANONICAL_TABLE)
expected_columns = [f"C{i}" for i in range(1, len(schema_definition) + 1)]

if result_df.columns != expected_columns:
    raise ValueError(
        f"Canonical 컬럼 불일치\n"
        f"Expected: {expected_columns}\n"
        f"Actual: {result_df.columns}"
    )

expected_count = canonical_df.count()
actual_count = result_df.count()
if expected_count != actual_count:
    raise ValueError(
        f"Canonical 행 수 불일치\n"
        f"Expected: {expected_count}\n"
        f"Actual: {actual_count}"
    )

log_info(f"Expected Rows: {expected_count}")
log_info(f"Actual Rows: {actual_count}")
display(result_df.limit(20))
log_info("Canonical Loading 성공")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
