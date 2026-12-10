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
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# 반려된 파일 1건의 Bronze 테이블 삭제. 세 값 모두 웹 백엔드가 보관한 적재 결과의 식별자다.
file_id = ""
batch_id = ""
customer_id = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
import sys

resource_base = notebookutils.nbResPath
if callable(resource_base):
    resource_base = resource_base()

builtin_resource_root = os.path.join(resource_base, "builtin")
delete_module_path = os.path.join(builtin_resource_root, "bronze_delete", "delete.py")
if not os.path.isfile(delete_module_path):
    raise FileNotFoundError(
        "Bronze 삭제 리소스를 찾을 수 없습니다: "
        f"{delete_module_path}. Notebook의 built-in Resources 동기화 상태를 확인하세요."
    )
if builtin_resource_root not in sys.path:
    sys.path.insert(0, builtin_resource_root)

from bronze_delete.delete import delete_bronze_file

# 검증 실패·소속 불일치·카탈로그/권한/삭제 오류는 예외로 전파되어 노트북과 파이프라인이 실패한다.
result = delete_bronze_file(
    spark=spark,
    file_id=file_id,
    batch_id=batch_id,
    customer_id=customer_id,
)
print(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json

notebookutils.notebook.exit(json.dumps(result, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
