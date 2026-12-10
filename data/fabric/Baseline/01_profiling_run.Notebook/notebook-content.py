# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "4ab7c2be-c0aa-b139-4679-a180fad801d9",
# META       "default_lakehouse_name": "LH_MAPS_Bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "14fd704d-2683-9bf6-43bb-03e0345ebe9b",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         },
# META         {
# META           "id": "4ab7c2be-c0aa-b139-4679-a180fad801d9",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# 실행 환경 및 모듈 경로 설정 설정

import os
import sys

# Fabric Notebook Resources 경로
resource_root = notebookutils.nbResPath

# Built-in Resources 루트
builtin_root = os.path.join(resource_root, "builtin")

# 경로 및 필수 파일 확인
required_files = [
    os.path.join(builtin_root, "profiling_config.py"),
    os.path.join(builtin_root, "profiling_functions.py"),
    os.path.join(builtin_root, "profiling_runner.py"),
    os.path.join(builtin_root, "integrated_profiling_builder.py"),
]

missing_files = [f for f in required_files if not os.path.isfile(f)]

if missing_files:
    raise FileNotFoundError(
        "Profiling 리소스 파일을 찾을 수 없습니다:\n"
        + "\n".join(missing_files)
    )

if builtin_root not in sys.path:
    sys.path.insert(0, builtin_root)

print("Profiling Resource Path:", builtin_root)
print("Profiling Scripts:", len(required_files))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from profiling_runner import run_all_sources

print("Profiling Runner import completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Spark 실행 환경 확인
print("=" * 60)
print("Fabric Profiling Environment")
print("=" * 60)

print("Spark Session Timezone:",
      spark.conf.get("spark.sql.session.timeZone"))

print("Default Lakehouse: LH_MAPS_Bronze")
print("Output Lakehouse: LH_MAPS_META")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# profiling 실행
all_results = run_all_sources(
    spark=spark
)

print("\n" + "=" * 60)
print("Profiling 실행 완료")
print("=" * 60)

for result in all_results:
    print(
        f"- {result['table_name']:35s} "
        f"rows={result['row_count']:,} "
        f"ingest_date={result.get('ingest_date', 'N/A')}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
