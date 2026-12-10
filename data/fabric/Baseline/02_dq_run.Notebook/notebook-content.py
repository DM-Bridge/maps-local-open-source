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
# META           "id": "359e1f82-c6bf-89ac-44e4-a9c13aa296ea",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         },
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

import os
import sys

# Built-in Resources 경로 확인
resource_root = notebookutils.nbResPath

required_names = [
    "dq_config.py",
    "dq_engine.py",
    "dq_functions.py",
]

resource_candidates = [
    os.path.join(resource_root, "builtin"),
    os.path.join(resource_root, "builtin", "src", "dq"),
]

builtin_root = next(
    (
        root for root in resource_candidates
        if all(os.path.isfile(os.path.join(root, name)) for name in required_names)
    ),
    None,
)

if builtin_root is None:
    checked_paths = [
        os.path.join(root, name)
        for root in resource_candidates
        for name in required_names
    ]
    raise FileNotFoundError(
        "DQ Python 리소스 3개를 찾지 못했습니다. 확인한 경로:\n"
        + "\n".join(checked_paths)
    )

spark.sparkContext.addPyFile(os.path.join(builtin_root, "dq_config.py"))
spark.sparkContext.addPyFile(os.path.join(builtin_root, "dq_functions.py"))

if builtin_root not in sys.path:
    sys.path.insert(0, builtin_root)

import dq_config
import dq_engine

print(f"DQ Built-in Resources: {builtin_root}")

# META Lakehouse의 Files/dq 폴더에 있는 규칙 CSV 동기화
workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
if not workspace_name:
    raise RuntimeError(
        "Fabric runtime context에서 currentWorkspaceName을 확인할 수 없습니다."
    )

dq_files_path = (
    f"abfss://{workspace_name}@onelake.dfs.fabric.microsoft.com/"
    "LH_MAPS_META.Lakehouse/Files/dq"
)

rule_csv = f"{dq_files_path}/dq_rule_def.csv"

rule_repository = dq_engine.RuleRepository(spark)
rule_repository.sync_from_csv(
    rule_csv,
    change_reason="Fabric dq_run 자동 동기화",
)
active_rules = rule_repository.load_current()

# CODE_EXISTS 규칙이 있을 때 코드 마스터 CSV 동기화
if any(rule["rule_type"] == "CODE_EXISTS" for rule in active_rules):
    code_master_csv = f"{dq_files_path}/code_master.csv"
    dq_engine.sync_code_master_from_csv(spark, code_master_csv)

# 활성 규칙의 대상 테이블 목록
target_tables = sorted({rule["target_table"] for rule in active_rules})
print(f"📋 [자동 감지된 검증 대상 테이블 목록]: {target_tables}")

runner = dq_engine.DQRunner(spark=spark)
total_summaries = []

# 기존 dq_result 이력은 삭제하지 않고 결과를 누적
for target_table in target_tables:
    print(f"\n{'=' * 50}")
    print(f"🚀 [DQ 실행 중] 대상 테이블: {target_table}")
    print(f"{'=' * 50}")

    dq_results, dq_summary = runner.run_table_dq(target_table=target_table)
    total_summaries.append(dq_summary)

    print(f"✅ [완료] {target_table} 검증 완료")

print("\n🎉 [모든 채널 DQ 검사 완료] dq_result 테이블에 결과가 누적되었습니다.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
