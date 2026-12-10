# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "7dc5028f-88fa-8c0b-41f3-0408682ef10e",
# META       "default_lakehouse_name": "LH_MAPS_GOLD",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "14fd704d-2683-9bf6-43bb-03e0345ebe9b",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         },
# META         {
# META           "id": "7dc5028f-88fa-8c0b-41f3-0408682ef10e",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Target Validation 실행: target_model 기반 자동 실행
# Gold Lakehouse의 `candidate`를 입력으로 검증하고 통과 데이터는 `gold`, 실패 데이터는 `quarantine`에 저장합니다.
# 규칙 참조와 처리 이력은 META Lakehouse의 `dbo.target_model`, `dbo.migration_trace`를 사용합니다.
# 기존 검증, PK 보정, FK 실행 순서, 재실행 저장 정책은 유지합니다.

# MARKDOWN ********************

# ## 0. Job Run ID
# Fabric Pipeline notebook activity에서 매개변수로 전달할 수 있습니다.

# CELL ********************

# Fabric Notebook parameter cell
job_run_id = None
SAVE = True

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
import sys

builtin_root = os.path.join(notebookutils.nbResPath, "builtin")
required_files = [
    os.path.join(builtin_root, name)
    for name in ("gold_validation_config.py", "gold_validation_runner.py", "mapping_config.py", "mapping_orchestrator.py")
]
missing_files = [path for path in required_files if not os.path.isfile(path)]
if missing_files:
    raise FileNotFoundError("Gold Validation Built-in Resources 파일 누락:\n" + "\n".join(missing_files))
for path in required_files:
    spark.sparkContext.addPyFile(path)
if builtin_root not in sys.path:
    sys.path.insert(0, builtin_root)

import gold_validation_config as gcfg
import gold_validation_runner as gv
import mapping_orchestrator as orch

validator = gv.TargetValidator.from_tables(spark)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. 검증 대상 자동 조회

# CELL ********************

targets = orch.discover_execution_targets(spark)
print(f"Validation 대상 (target_model ∩ SUPPORTED_TARGET_TABLES): {targets}")
if not targets:
    raise RuntimeError("검증 대상이 없습니다. LH_MAPS_META__dbo.target_model과 mapping_config를 확인하세요.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Target별 순차 검증

# CELL ********************

summaries = {}
for target_table in targets:
    print(f"\n{'=' * 60}\n[{target_table}] Validation 시작\n{'=' * 60}")
    candidate_table = gcfg.gold_candidate_table(target_table)
    if not spark.catalog.tableExists(candidate_table):
        print(f"⚠️ {candidate_table} 없음 - 03_mapping_run Notebook을 먼저 실행하세요. 이 Target은 건너뜁니다.")
        continue

    passed, failed, summary = validator.run(target_table, job_run_id=job_run_id)
    summaries[target_table] = summary
    match = summary["input_count"] == summary["loaded_count"] + summary["quarantined_count"]
    print(f"입력 {summary['input_count']} = 적재 {summary['loaded_count']} + 격리 {summary['quarantined_count']} "
          f"{'✅ 대사 일치' if match else '❌ 불일치'}")
    for rule_id, count in sorted(summary["violations_by_rule"].items(), key=lambda item: -item[1]):
        print(f"    위반 {rule_id}: {count}건")
    if summary["relationship_rules_skipped"]:
        print(f"⚠️ 검증되지 않은 FK: {summary['relationship_rules_skipped']}")
    if SAVE:
        for label, table in validator.save(passed, failed, summary).items():
            print(f"✅ {label}: {table}")
    else:
        print("SAVE=False: 저장하지 않았습니다.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. 전체 결과 요약

# CELL ********************

print("Validation 전체 완료:", list(summaries.keys()))
for target_table, summary in summaries.items():
    print(f"  {target_table:10s} 적재={summary['loaded_count']:>6}  격리={summary['quarantined_count']:>6}  "
          f"미검증 FK={len(summary['relationship_rules_skipped'])}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
