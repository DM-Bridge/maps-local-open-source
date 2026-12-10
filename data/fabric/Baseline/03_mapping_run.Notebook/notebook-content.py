# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "359e1f82-c6bf-89ac-44e4-a9c13aa296ea",
# META       "default_lakehouse_name": "LH_MAPS_SILVER",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "14fd704d-2683-9bf6-43bb-03e0345ebe9b",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         },
# META         {
# META           "id": "7dc5028f-88fa-8c0b-41f3-0408682ef10e",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         },
# META         {
# META           "id": "359e1f82-c6bf-89ac-44e4-a9c13aa296ea",
# META           "workspace_id": "00000000-0000-0000-0000-000000000000"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Mapping Execution: target_model 기반 자동 실행
# # MAGIC
# 이전 버전은 `TARGET_TABLE`을 노트북 파라미터로 하나씩 지정하고, `CUSTOMER`만 `IS_CUSTOMER` 분기로
# 특수 처리했다. 이제 `meta.target_model`에 정의된 Target(`SUPPORTED_TARGET_TABLES`와의 교집합)을
# `mapping_orchestrator.discover_execution_targets()`로 자동 조회해 순회하며,
# 각 Target을 `mapping_orchestrator.run_target()` 하나로 실행한다 - Target별 하드코딩 분기가 없다.
# # MAGIC
# Target 유형(DIRECT/ENTITY/MASTER) 판정, 소스 자동 조회, `integrate()`/`load_master_data()` 호출
# 시점은 모두 `run_target()` 내부(이전 단계에서 검증 완료)가 담당한다. 이 노트북은 "무엇을 순회할지"와
# "결과를 어떻게 보여줄지"만 담당한다.

# MARKDOWN ********************

# ## 0. Job Run ID 수신
# Job 설정의 base_parameters(`job_run_id`: `{{job.run_id}}`)로 전달된 값을 읽는다. 대화형으로
# 직접 실행하면(Job 없이) 빈 값이 들어오고, 아래에서 None으로 처리해 그대로 진행한다.

# CELL ********************

# Fabric Notebook parameter cell: Pipeline notebook activity can override this value.
job_run_id = None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import os
import sys

# Fabric Built-in Resources 경로 확인 및 Python 모듈 로드
builtin_root = os.path.join(notebookutils.nbResPath, "builtin")
required_files = [
    os.path.join(builtin_root, name)
    for name in ("mapping_config.py", "mapping_engine.py", "mapping_orchestrator.py")
]
missing_files = [path for path in required_files if not os.path.isfile(path)]
if missing_files:
    raise FileNotFoundError(
        "Mapping Built-in Resources 파일을 찾을 수 없습니다:\n" + "\n".join(missing_files)
    )
for path in required_files:
    spark.sparkContext.addPyFile(path)
if builtin_root not in sys.path:
    sys.path.insert(0, builtin_root)

import mapping_config as cfg
import mapping_engine as engine_mod
import mapping_orchestrator as orch

# META Lakehouse Files/mapping/target_model.csv를 실행마다 전체 스냅샷으로 동기화한다.
workspace_name = notebookutils.runtime.context.get("currentWorkspaceName")
if not workspace_name:
    raise RuntimeError("Fabric runtime context에서 currentWorkspaceName을 확인할 수 없습니다.")

def normalize_metadata_headers(dataframe, source_name):
    headers = [column.strip().upper() for column in dataframe.columns]
    if len(headers) != len(set(headers)):
        raise ValueError(f"{source_name}에 대소문자/공백 정규화 후 중복되는 컬럼명이 있습니다.")
    return dataframe.toDF(*headers)
target_model_csv = (
    f"abfss://{workspace_name}@onelake.dfs.fabric.microsoft.com/"
    f"{cfg.META_LAKEHOUSE}.Lakehouse/Files/mapping/target_model.csv"
)
target_model_df = normalize_metadata_headers(
    spark.read.option("header", "true").option("inferSchema", "true").csv(target_model_csv),
    "target_model.csv",
)
required_columns = {"TABLE_NAME", "COLUMN_NAME", "KEY"}
missing_columns = required_columns - {column.upper() for column in target_model_df.columns}
if missing_columns:
    raise ValueError("target_model.csv 필수 컬럼이 없습니다: " + ", ".join(sorted(missing_columns)))
target_model_table = cfg.TARGET_MODEL_TABLE
(target_model_df.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(target_model_table))
print(f"target_model 동기화 완료: {target_model_table} ({target_model_df.count():,} rows)")

# AI 연동 전 임시 원천: META Lakehouse Files/mapping/mapping_definition.csv
mapping_definition_csv = (
    f"abfss://{workspace_name}@onelake.dfs.fabric.microsoft.com/"
    f"{cfg.META_LAKEHOUSE}.Lakehouse/Files/mapping/mapping_definition.csv"
)
mapping_definition_df = normalize_metadata_headers(
    spark.read.option("header", "true").option("inferSchema", "false").csv(mapping_definition_csv),
    "mapping_definition.csv",
)
required_mapping_columns = {
    "MAPPING_ID", "VERSION", "SOURCE_SYSTEM", "TARGET_TABLE", "TARGET_COLUMN",
    "SOURCE_COLUMN", "TARGET_DATATYPE", "MAPPING_TYPE", "PROCESS_TYPE",
    "REVIEW_STATUS", "FINAL_MIGRATION_APPLY_YN",
}
missing_mapping_columns = required_mapping_columns - {
    column.upper() for column in mapping_definition_df.columns
}
if missing_mapping_columns:
    raise ValueError(
        "mapping_definition.csv 필수 컬럼이 없습니다: "
        + ", ".join(sorted(missing_mapping_columns))
    )
duplicate_mapping_ids = (
    mapping_definition_df.groupBy("MAPPING_ID").count().filter("count > 1").limit(10).collect()
)
if duplicate_mapping_ids:
    raise ValueError(
        "mapping_definition.csv의 MAPPING_ID 중복: "
        + ", ".join(row["MAPPING_ID"] for row in duplicate_mapping_ids)
    )
(mapping_definition_df.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true").saveAsTable(cfg.MAPPING_DEFINITION_TABLE))
print(
    f"mapping_definition 동기화 완료: {cfg.MAPPING_DEFINITION_TABLE} "
    f"({mapping_definition_df.count():,} rows)"
)

def sync_mapping_metadata_csv(file_name, table_name, required_columns, label):
    csv_path = (
        f"abfss://{workspace_name}@onelake.dfs.fabric.microsoft.com/"
        f"{cfg.META_LAKEHOUSE}.Lakehouse/Files/mapping/{file_name}"
    )
    metadata_df = normalize_metadata_headers(
        spark.read.option("header", "true").option("inferSchema", "false").csv(csv_path),
        file_name,
    )
    present_columns = set(metadata_df.columns)
    missing = required_columns - present_columns
    if missing:
        raise ValueError(f"{file_name} 필수 컬럼 누락: " + ", ".join(sorted(missing)))
    (metadata_df.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable(table_name))
    print(f"{label} 동기화 완료: {table_name} ({metadata_df.count():,} rows)")
    return metadata_df

code_mapping_df = sync_mapping_metadata_csv(
    "code_mapping.csv",
    cfg.CODE_MAPPING_TABLE,
    {"SOURCE_SYSTEM", "SOURCE_COLUMN", "TARGET_CODE_GROUP_ID", "MAPPING_STATUS",
     "SOURCE_CODE", "TARGET_CODE"},
    "code_mapping",
)
entity_integration_df = sync_mapping_metadata_csv(
    "entity_integration_definition.csv",
    cfg.ENTITY_INTEGRATION_TABLE,
    {"TARGET_ENTITY", "INTEGRATION_TYPE", "MATCHING_RULE", "MATCHING_KEY_COLUMNS",
     "CONFLICT_RULE", "CONFLICT_REFERENCE", "REVIEW_STATUS", "FINAL_MIGRATION_APPLY_YN"},
    "entity_integration_definition",
)

# PRODUCT_MAPPING은 아직 준비되지 않았으면 해당 FK 컬럼을 deferred 상태로 남긴다.
if not spark.catalog.tableExists(cfg.PRODUCT_MAPPING_TABLE):
    print(
        "⚠️ PRODUCT_MAPPING 테이블이 없어 PRD_ID 매핑은 보류됩니다. "
        "해당 후보를 최종 Gold로 승격하기 전에 크로스워크를 준비해야 합니다."
    )

engine = engine_mod.MappingEngine.from_tables(spark)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 0. 사전조건 검증: 전체 Target의 적용 승인 매핑 준비 여부
# SUPPORTED_TARGET_TABLES 중 하나라도 준비되지 않았으면 여기서 멈춘다 - 일부 Target만
# 실행하거나 건너뛰지 않는다.

# CELL ********************

orch.assert_all_targets_ready(spark)
print("✅ 전체 Target의 적용 승인 매핑이 준비되었습니다. Mapping Execution을 시작합니다.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. 실행 대상 자동 조회

# CELL ********************

targets = orch.discover_execution_targets(spark)
print(f"Mapping Execution 대상 (target_model ∩ SUPPORTED_TARGET_TABLES): {targets}")
if not targets:
    raise RuntimeError(
        "실행 대상이 없습니다. target_model 정리(target_model_cleanup.py) 이후 SUPPORTED_TARGET_TABLES와 "
        "겹치는 TABLE_NAME이 하나도 없는지 확인하세요."
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Target별 순차 실행

# CELL ********************

results = {}
for target_table in targets:
    print(f"\n{'=' * 60}\n[{target_table}] Mapping Execution 시작\n{'=' * 60}")
    result = orch.run_target(engine, target_table, job_run_id=job_run_id)
    results[target_table] = result

    print(f"integration_type = {result['integration_type']}")
    print(f"sources          = {result['sources']}")
    if "integration_result" in result:
        print(f"integrate 결과   = {result['integration_result']}")
    if "master_load_result" in result:
        print(f"master 적재 결과 = {result['master_load_result']}")
    if "note" in result:
        print(f"비고             = {result['note']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. 전체 결과 요약

# CELL ********************

print("Mapping Execution 전체 완료:", list(results.keys()))
for target_table, result in results.items():
    n_rows = None
    table = cfg.gold_candidate_table(target_table)
    if spark.catalog.tableExists(table):
        n_rows = spark.table(table).count()
    print(f"  {target_table:10s} integration_type={result['integration_type']:8s} "
          f"gold_candidate 행수={n_rows}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
