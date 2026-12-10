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
# META           "id": "3aa296ea-a9c1-44e4-89ac-c6bf359e1f82"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# Cell 1. Parameters
# 사람이 직접 실행하는 Silver 적재 노트북이다. 파이프라인(PL_BRONZE_LOAD Test)에는 연결되어 있지 않다.
# - batch_id: 적재할 Bronze 배치 ID
# - file_ids: Silver로 올릴 file_id 목록 (JSON 배열 문자열 또는 쉼표 구분). 예: ["aaaa...", "bbbb..."]
# - pipeline_run_id: 실행 추적용 ID. 비워 두면 임의 ID를 생성한다.

# PARAMETERS CELL ********************

pipeline_run_id = ""
batch_id = ""
file_ids = "[]"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 2. Built-in Resources 및 import

# CELL ********************

import json
import os
import sys
import uuid

resource_base = notebookutils.nbResPath
if callable(resource_base):
    resource_base = resource_base()
builtin_resource_root = os.path.join(resource_base, "builtin")
required_resources = [
    "silver_load/__init__.py",
    "silver_load/silver_config.py",
    "silver_load/silver_repository.py",
    "silver_load/silver_loader.py",
]
missing_resources = [
    path for path in required_resources
    if not os.path.isfile(os.path.join(builtin_resource_root, path))
]
if missing_resources:
    raise FileNotFoundError("Silver Load Built-in Resources가 누락되었습니다: " + ", ".join(missing_resources))
if builtin_resource_root in sys.path:
    sys.path.remove(builtin_resource_root)
sys.path.insert(0, builtin_resource_root)

from silver_load.silver_loader import parse_file_ids, run_silver_load

print(f"MAPS Silver Load Built-in Resources loaded: {builtin_resource_root}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 3. Parameter 검증

# CELL ********************

if not isinstance(batch_id, str) or not batch_id.strip():
    raise ValueError("batch_id 파라미터가 필요합니다.")
batch_id = batch_id.strip()
file_id_list = parse_file_ids(file_ids)
for item in file_id_list:
    if not all(character.isalnum() or character in "-_" for character in item):
        raise ValueError(f"file_id에는 영문자, 숫자, 하이픈, 밑줄만 사용할 수 있습니다: {item}")
pipeline_run_id = (pipeline_run_id or "").strip() or f"manual-{uuid.uuid4()}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 4. Candidate → Silver 적재
# - 파일별로 독립 적재한다. 하나가 실패해도 나머지는 계속하고, 마지막에 실패가 있으면 오류로 끝낸다.
# - 같은 입력으로 다시 실행하면 이미 적재된 파일은 SKIPPED, 실패한 파일만 다시 적재한다.
# - 격리(quarantine) 건수는 보지 않는다. 격리 0건이어도 동일하게 적재한다.

# CELL ********************

summary = run_silver_load(
    spark,
    pipeline_run_id=pipeline_run_id,
    batch_id=batch_id,
    file_ids=file_id_list,
)
for item in summary:
    print(
        f"{item['status']}: file_id={item['file_id']}, dq_run_id={item['dq_run_id']}, "
        f"rows={item['loaded_row_count']}, silver={item['silver_table']}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 5. 결과 반환

# CELL ********************

notebookutils.notebook.exit(json.dumps({
    "batch_id": batch_id,
    "loaded": [item["file_id"] for item in summary if item["status"] == "LOADED"],
    "skipped": [item["file_id"] for item in summary if item["status"] == "SKIPPED"],
}))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

