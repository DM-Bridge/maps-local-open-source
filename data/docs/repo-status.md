# MAPS Fabric 저장소 현황 (코드 버전 ↔ Fabric 항목 ↔ 입출력 대응표)

- **기준일:** 2026-11-18 (`git fetch` 후 `origin/develop` = `b4020da` 기준)
- **저장소(Git):** https://github.com/uuhlynn-oss/maps-fabric-data-pipeline
- **Fabric Workspace ID:** `61328685-0422-4aff-b239-d862b0549a96`
- **주의:** Git 저장소에서 읽은 값이다. 워크스페이스에 실제 동기화된 커밋은 저장소만으로 알 수 없으므로 Fabric Git 연동 화면에서 대조한다 (8절).

---

## 1. 한눈에 보기

| 항목 | 값 |
| --- | --- |
| **배포 기준 폴더** | **`fabric/Data_Pipeline_Validation/`** (`develop`, 커밋 `b4020da` `chore(pipeline): fabric - add Data_Pipeline_Validation deployment baseline`) |
| 2차 기준 (배포 대상 아님) | `fabric/Baseline/` |
| 테스트·개발 진행 중 (`006_silver_load_blk` 포함: DQ candidate → Silver 수동 적재, 파이프라인 미연결. `docs/silver-load.html`) | `fabric/Development_bolyun/` |
| 실질적 개발 브랜치 | `origin/develop` — `main`보다 **129커밋 앞섬**, main에만 있는 커밋 0 |
| `main` | `71fb582` (2026-11-05) 정지. 운영 배포 승인 전에는 병합하지 않는다 |
| 태그 | 없음 |

---

## 2. 폴더 역할 구분 (develop 기준)

| 폴더 (`fabric/` 아래) | 역할 | 배포 | 항목 |
| --- | --- | --- | --- |
| **`Data_Pipeline_Validation/`** | **배포 기준** (검증된 코드) | **대상** | 노트북 4 + 파이프라인 1 |
| `Baseline/` | 2차 기준 (main 시점 01~04 + 이전 Bronze) | 아님 | 노트북 5 + 파이프라인 1 |
| `Development_bolyun/` | 테스트·개발 진행 중 | 아님 | 노트북 5 + 파이프라인 2 |
| `Dev_Task/` | 보조 작업 | 아님(확인 필요) | CopyJob 1 |
| `fabric/` 직속 | 공용 Lakehouse 4개 | — | LH_MAPS_{Bronze,META,SILVER,GOLD} |

---

## 3. 항목 ↔ ID 대응표

### 3-1. 배포 기준 — `fabric/Data_Pipeline_Validation/`

| 항목 | 종류 | logicalId | 저장소 경로 |
| --- | --- | --- | --- |
| `001_bronze_load` | Notebook | `20fafe33-f928-9e17-438d-4fd8a692160b` | `001_bronze_load.Notebook/` |
| `002_schema_management` | Notebook | `8aaff2ce-7f4a-9fff-4bf0-978d87004941` | `002_schema_management.Notebook/` |
| `003_data_type_inference` | Notebook | `16832f70-9a6d-a81d-4df4-af3f83102254` | `003_data_type_inference.Notebook/` |
| `004_profiling_run` | Notebook | `a9788492-89cb-b9ad-4cd5-0b800f7779c5` | `004_profiling_run.Notebook/` |
| `technical_dq` | Notebook | `27078518-24ce-4433-bbf9-5c68998b532d` | `technical_dq.Notebook/` |
| `PL_BRONZE` | DataPipeline | `237913f9-646d-9181-41a1-7884c4de34ec` | `PL_BRONZE.DataPipeline/` |

### 3-2. 2차 기준 — `fabric/Baseline/` (배포 대상 아님)

| 항목 | 종류 | logicalId |
| --- | --- | --- |
| `00_bronze_load ver3` | Notebook | `f2cae474-ec72-af9a-4f1d-21a67ee863bb` |
| `01_profiling_run` | Notebook | `f2375bcb-ae58-afa1-4858-a3d6acb48062` |
| `02_dq_run` | Notebook | `9f787cc0-c03e-9ea1-4046-4453fcfe41a0` |
| `03_mapping_run` | Notebook | `1c6b01e9-7579-a820-4b4f-ddd400d7c137` |
| `04_gold_validation_run` | Notebook | `8abb36d5-f586-9d64-43d1-7020254267a5` |
| `PL_BRONZE_LOAD` | DataPipeline | `027393cc-d536-9080-44a7-9c4f6d6e13e0` |

### 3-3. 테스트·개발 — `fabric/Development_bolyun/`

| 항목 | 종류 | logicalId |
| --- | --- | --- |
| `001_schema_management_blk` | Notebook | `4f6c24bc-7789-bbae-42cf-853d095bb75c` |
| `002_canonical_loading_blk` | Notebook | `c643e73b-8021-be46-487a-8d0f4c2e2b56` |
| `003_type_inference_blk` | Notebook | `b71f8a9d-2b34-4a4f-a48b-3d2f6f10e901` |
| `004_profiling_blk` | Notebook | `4b4f2b3c-75bb-49e2-a8f5-19b386c74f01` |
| `00_bronze_load Copy_blk` | Notebook | `c0a8c0df-d3e1-a82f-482e-748af8a3b601` |
| `005_dq_run_blk` | Notebook | `a04cf8e1-23c2-47d2-9f18-81c865fa429a` |
| `006_silver_load_blk` | Notebook | `c89e11f8-2994-4d9f-af1d-9d50fcf21d8a` |
| `PL_BRONZE_LOAD Test` | DataPipeline | `6c447004-e5e0-86c6-4b37-5fd3ee61716a` |
| `PL_SILVER Test1.0` | DataPipeline | `d97261c1-06cb-4f86-ae8d-958898b0fb1e` |

### 3-4. 공용 Lakehouse / 보조

| 이름 | logicalId (`.platform`) | 실제 Lakehouse ID (노트북 META `default_lakehouse`) | 저장소 경로 |
| --- | --- | --- | --- |
| `LH_MAPS_Bronze` | `4ab7c2be-c0aa-b139-4679-a180fad801d9` | `fad801d9-a180-4679-b139-c0aa4ab7c2be` | `fabric/LH_MAPS_Bronze.Lakehouse/` |
| `LH_MAPS_META` | `14fd704d-2683-9bf6-43bb-03e0345ebe9b` | `345ebe9b-03e0-43bb-9bf6-268314fd704d` | `fabric/LH_MAPS_META.Lakehouse/` |
| `LH_MAPS_SILVER` | `359e1f82-c6bf-89ac-44e4-a9c13aa296ea` | `3aa296ea-a9c1-44e4-89ac-c6bf359e1f82` | `fabric/LH_MAPS_SILVER.Lakehouse/` |
| `LH_MAPS_GOLD` | `7dc5028f-88fa-8c0b-41f3-0408682ef10e` | `682ef10e-0408-41f3-8c0b-88fa7dc5028f` | `fabric/LH_MAPS_GOLD.Lakehouse/` |
| `from_silvercandidate_to_silver` (CopyJob) | `36ee2e7b-2638-b57e-4516-0f4860956e63` | — | `fabric/Dev_Task/...CopyJob/` |

- **ID가 두 종류다.** `logicalId`는 Git 연동용, 노트북이 참조하는 값은 워크스페이스의 실제 ID다. Fabric 사이트/CLI에서 보이는 ID는 후자와 비교한다.
- 항목이 있는 폴더 이름에 공백이 있는 경우(`00_bronze_load ver3`, `PL_BRONZE_LOAD Test` 등)가 있으니 경로를 따옴표로 감싼다.

---

## 4. 배포 기준 파이프라인 `PL_BRONZE` (Data_Pipeline_Validation)

```
PL_BRONZE  (파라미터: customer_name, customer_id, ingest_date, batch_id)
 └─ Bronze_Load   → 001_bronze_load        (exit 값으로 file_ids 반환)
     └─ ForEach_File (file_ids 각각, 개별 file_id)
         ├─ Schema_Management     → 002_schema_management   (batch_id, file_id)
         ├─ Data_Type_inference   → 003_data_type_inference (batch_id, file_id) ← 002 성공 후
         └─ Technical_DQ          → technical_dq           (pipeline_run_id, batch_id, file_id) ← 003 성공 후
```

- `004_profiling_run`은 **파이프라인에 포함되어 있지 않다.** 수동(또는 별도) 실행이다.
- 파이프라인은 노트북을 workspaceId `0000...`(상대 참조) + 위 logicalId로 호출한다.
- 파이프라인 파라미터 기본값(`ingest_date`, `batch_id`, `customer_id`)은 테스트용 값이므로 실행 시 덮어써야 한다.

---

## 5. 모듈별 입출력 (배포 기준 `Data_Pipeline_Validation`)

표기: **[Fabric]** = Fabric 워크스페이스 안의 Lakehouse 위치, **[Git]** = 저장소 파일 위치. 코드 상수에서 읽은 값이며 실제 테이블 존재는 확인하지 않았다.

### 5-1. 모듈 한 장 요약

| 모듈 | 입력 | 출력 |
| --- | --- | --- |
| **001_bronze_load** | `LH_MAPS_Bronze` **Files**: `Files/landing/ingest_date={d}/batch_id={b}/customer_id={c}/customer_name={n}/*.{csv,txt,xlsx,json}` | `LH_MAPS_Bronze__dbo.bronze_file_{file_id(hex)}` (Delta) + 파이프라인에 `file_ids`/`file_count` 반환 |
| **002_schema_management** | `LH_MAPS_Bronze__dbo.bronze_file_{file_id}` | `LH_MAPS_META__schema_registry.schema_definition`, `LH_MAPS_META__schema_registry.file_schema_mapping` (Delta) |
| **003_data_type_inference** | `LH_MAPS_Bronze__dbo.bronze_file_{file_id}` (batch_id로 필터), `file_schema_mapping`, `schema_definition` | `LH_MAPS_META__schema_registry.file_type_inference` (Delta, append) + **Files** JSON |
| **004_profiling_run** | `LH_MAPS_Bronze__dbo.bronze_file_{file_id}`, `file_schema_mapping`, `schema_definition`, `file_type_inference` | `LH_MAPS_META__profiling.column_profile` (Delta, `(batch_id, file_id)` 교체) |

### 5-2. 모듈별 상세

#### 001_bronze_load
| 구분 | 위치 | 저장소 | 비고 |
| --- | --- | --- | --- |
| 입력 | CSV 파일 `Files/landing/ingest_date=.../batch_id=.../customer_id=.../customer_name=.../` | Fabric: `LH_MAPS_Bronze` Files | 폴더가 없거나 비었으면 실패. 지원하지 않는 확장자와 데이터 행 없는 빈 파일도 실패(형식별 정책은 `docs/bronze-load.md`) |
| 입력 | `files` 매개변수(JSON): `[{"file_id", "file_name"}, ...]` | 웹 백엔드 → 파이프라인 | `file_id`는 백엔드 발급값을 그대로 사용(생성·변환 없음). 누락·형식 오류·Landing 파일과 불일치하면 배치 전체 실패 |
| 출력 | `bronze_file_{file_id hex}` Delta 테이블 | Fabric: `LH_MAPS_Bronze` Tables(`dbo`) | `overwrite`. `file_id`는 웹 백엔드가 전달한 값이므로 같은 `file_id`로 재실행하면 같은 테이블 |
| 출력 컬럼 | 계보 컬럼 `__maps_meta_file_id`, `__maps_meta_batch_id` | 〃 | 이후 모듈이 batch/file로 필터할 때 사용 |
| 반환 | `file_ids`, `file_count` (노트북 exit 값) | 파이프라인 | `PL_BRONZE`의 ForEach 입력 |
| 코드 | `001_bronze_load.Notebook/Resources/builtin/bronze_load/{settings,ingest}.py` | Git | |

#### 002_schema_management
| 구분 | 위치 | 저장소 | 비고 |
| --- | --- | --- | --- |
| 입력 | `bronze_file_{file_id}` | Fabric: `LH_MAPS_Bronze` | 시스템 컬럼(`__maps_meta_` 접두)은 스키마 대상에서 제외하는 구조 |
| 출력 | `schema_registry.schema_definition` | Fabric: `LH_MAPS_META` Tables | 스키마 정의(append). 같은 스키마는 해시로 식별 |
| 출력 | `schema_registry.file_schema_mapping` | Fabric: `LH_MAPS_META` Tables | file_id ↔ schema_id 매핑(merge, 키: `file_id`) |
| 출력(코드만 있음) | `Files/schemas/{schema_id}.json` | Fabric: `LH_MAPS_META` Files | `schema_json_writer.py`가 있으나 이 노트북이 호출하는지는 확인하지 못했다 |
| 코드 | `002_schema_management.Notebook/Resources/builtin/{common,schema_management}/` | Git | |

#### 003_data_type_inference
| 구분 | 위치 | 저장소 | 비고 |
| --- | --- | --- | --- |
| 입력 | `bronze_file_{file_id}` (batch_id 필터), `file_schema_mapping`, `schema_definition` | Fabric: Bronze / META | 매핑이 정확히 1건이 아니면 실패 |
| 출력 | `schema_registry.file_type_inference` | Fabric: `LH_MAPS_META` Tables | 규칙 기반 샘플 추론(`RULE_BASED_SAMPLE`, 기본 샘플 10%, 최대 10,000행, seed 42). append |
| 출력 | `Files/schemas/{batch_id}/{file_id}.json` | Fabric: `LH_MAPS_META` Files | 원자적 쓰기(tmp → 확정). 경로 기준은 `common/config.py`의 `FILE_SCHEMA_JSON_BASE_PATH` (abfss, META Lakehouse `Files/schemas`) |
| 코드 | `003_data_type_inference.Notebook/Resources/builtin/{common,type_inference}/` | Git | |

#### 004_profiling_run
| 구분 | 위치 | 저장소 | 비고 |
| --- | --- | --- | --- |
| 입력 | `bronze_file_{file_id}`, `file_schema_mapping`, `schema_definition`, `file_type_inference` | Fabric: Bronze / META | 매핑·정의·추론 테이블 중 하나라도 없으면 실패 |
| 출력 | `profiling.column_profile` | Fabric: `LH_MAPS_META` Tables | 컬럼별 기본 통계와 형식 적합성. `(batch_id, file_id)` 범위를 커밋 1회로 교체. 기존 환경은 [전환 절차](profiling-unified-table-migration.md) 필요 |
| 코드 | `004_profiling_run.Notebook/Resources/builtin/profiling/{profiling_functions,profiling_repository,profiling_runner}.py` | Git | **파이프라인 밖** |

### 5-3. 저장소 위치 정리 (Git ↔ Fabric)

| 구분 | Git | Fabric |
| --- | --- | --- |
| 노트북 코드 | `fabric/Data_Pipeline_Validation/<이름>.Notebook/notebook-content.py` | 워크스페이스 노트북 (Git 연동) |
| 모듈 코드 | `.../Resources/builtin/**` | 노트북 Built-in Resources (`includeResourcesInGit: on`) |
| 원본 CSV | **Git에 없음** | `LH_MAPS_Bronze` Files `landing/...` |
| Delta 테이블 | **Git에 없음** (테이블 데이터는 올라오지 않음) | `LH_MAPS_Bronze.dbo.*`, `LH_MAPS_META.{schema_registry,profiling}.*` |
| 스키마 JSON | **Git에 없음** | `LH_MAPS_META` Files `schemas/...` |
| 파이프라인 | `PL_BRONZE.DataPipeline/pipeline-content.json` | 워크스페이스 파이프라인 |
| `src/data_pipeline/**` | 개발용 파이썬 패키지(`schema_management`, `canonical_loading`, `type_inference`, `common`) | 노트북 리소스 사본과 짝 (동기화는 `tests/test_notebook_builtin_resource_sync.py`) |

> `common/config.py`에는 `LH_MAPS_SILVER__dbo.canonical_staging`(`CANONICAL_TABLE`)도 정의되어 있으나 배포 기준 4개 노트북 어디에서도 쓰지 않는 것으로 보인다. canonical 적재 코드는 `Development_bolyun/002_canonical_loading`에 있다.

---

## 6. 2차 기준 `Baseline/` 입출력 (참고, 배포 대상 아님)

main 시점의 Silver → Gold 흐름이다. 배포 기준에는 아직 포함되지 않았다.

| 모듈 | 입력 | 출력 |
| --- | --- | --- |
| `01_profiling_run` | `LH_MAPS_Bronze__dbo.bronze_{source}` | `LH_MAPS_META` (dbo) 프로파일 결과 |
| `02_dq_run` | `LH_MAPS_Bronze` Bronze 테이블, `LH_MAPS_META__dbo.{code_master, dq_rule_def, code_mapping}` | `LH_MAPS_META__dbo.{dq_result, dq_cleansing_detail}`, `LH_MAPS_SILVER` 스키마 `candidate`, `quarantine` |
| `03_mapping_run` | `LH_MAPS_SILVER__silver.{source}`, `LH_MAPS_META__dbo.{target_model, maps_review, code_mapping_asis_tobe, entity_integration_definition}`, META Files `mapping/*.csv` | `LH_MAPS_GOLD` 스키마 `candidate`, `mapping_error`, `entity_lineage`, `master_data` |
| `04_gold_validation_run` | `LH_MAPS_GOLD__candidate.{target}`, `LH_MAPS_META__dbo.{target_model, migration_trace}` | `LH_MAPS_GOLD__gold.{target}`, `LH_MAPS_GOLD__quarantine.{target}` |
| CopyJob (`Dev_Task`) | `LH_MAPS_SILVER__candidate.{source}` | `LH_MAPS_SILVER__silver.{source}` (overwrite) |

- 소스 시스템: INBOUND, OUTBOUND, SALESFORCE, HOMEPAGE, CHATBOT, PRODUCT_MASTER. Target: COUNSEL, COMPLAINT, CUSTOMER, CONTRACT.
- 03과 04의 `mapping_config.py`, `mapping_orchestrator.py`는 같은 파일의 사본이다 (main 시점 동일 확인). 한쪽만 고치면 어긋난다.
- 이 표는 main 시점 코드에서 읽은 값이다. 배포 기준의 새 구조(`schema_registry`, `bronze_file_*`)와 테이블 이름 규칙이 다르다 (`bronze_{source}` ↔ `bronze_file_{file_id}`).

---

## 7. 브랜치·워크트리 현황

| 브랜치 | 커밋 | 위치 | 내용 |
| --- | --- | --- | --- |
| `main` | `71fb582` | 저장소 루트(현재 체크아웃) | 11/05 정지. Gold Validation 안정화까지 |
| `origin/develop` | `b4020da` | 원격 | 배포 기준 폴더 추가(작성: bolyunkim). 그 전에 AI 연동 PR #27/#28을 revert(#46/#47) |
| `feat/bronze-permissive-record-id` | `20d6d1a` | `.worktrees/bronze-permissive` | Bronze CSV PERMISSIVE 읽기 + 논리 record ID (원격 있음, develop 미반영) |
| `feat/primary-dq` | `20d6d1a` | `.worktrees/primary-dq` | 위와 같은 커밋 (로컬만) |
| `docs/dq-architecture` | `c7328b9` | `.worktrees/dq-architecture` | 1차 DQ 상세 설계 문서 |
| `feat/profiling-type-aware-profiles` / `docs/profiling-v2-guide` / `feat/type_inference-filewise-json` | `7d59526` / `0ad749f` / `18ada37` | `.worktrees/...` | 원격 삭제됨 — develop에 PR #42/#44/#43으로 반영 완료 |
| `revert/pr-27-ai-stage12` / `revert/pr-28-ai-silver-upstream` | `34abdde` / `69bc568` | `.worktrees/...` | 원격 삭제됨 — PR #46/#47로 반영 완료 |
| `origin/fix/bronze-filename-contract`, `origin/fix/profiling-dq-batch` | `f4216fb`, `3b798c3` | 원격만 | 11/16 문서 변경, 분기점이 오래됨 (develop보다 94커밋 뒤) |

정리 후보: "원격 삭제됨" 워크트리/브랜치는 이미 develop에 반영됐다. 정리 여부는 작성자 확인 후 결정한다.

---

## 8. 연결 작업 시 확인 체크리스트

1. **Fabric 워크스페이스 → Git 연동 화면**에서 연결 브랜치와 마지막 동기화 커밋을 확인한다. 배포 기준을 쓰려면 `develop`(`b4020da` 이후)여야 한다.
2. 노트북의 기본 Lakehouse는 노트북 상단 `# META`의 `default_lakehouse` ID로 확인한다 (3-4절의 "실제 Lakehouse ID"와 비교).
3. 배포 기준 4개 노트북은 모두 기본 Lakehouse가 `LH_MAPS_Bronze`이고, META(`345ebe9b-...`)를 추가로 연결해 쓴다. 002~004는 Bronze와 META를 함께 연결해야 동작한다.
4. `PL_BRONZE`의 노트북 참조 ID 4개(001·002·003·005)가 `Data_Pipeline_Validation`의 logicalId(3-1절)와 일치하는지 확인한다. 일치 여부는 이번에 코드에서 확인했다: 파이프라인이 호출하는 ID `20fafe33...`(001), `8aaff2ce...`(002), `16832f70...`(003), `27078518...`(005)는 3-1절 표와 같다.
5. `Baseline/PL_BRONZE_LOAD`는 아직 `Development_bolyun/00_bronze_load Copy_blk`를 호출한다. 배포 기준과 별개이므로 영향은 없지만 혼동하지 않는다.
6. CopyJob은 연결(`connection`) ID `99984b06-6470-4e5e-846c-8884233b4654`를 쓴다. 워크스페이스를 옮기면 다시 맞춘다.
7. 스키마 JSON 쓰기 경로는 META의 `workspace_id`/`lakehouse_id`를 `common/config.py`에 하드코딩한다(`61328685-...`, `345ebe9b-...`). 다른 워크스페이스로 배포하면 이 값을 바꿔야 한다.

---

## 9. 테스트·CI

| 대상 | 실행 방법 | 비고 |
| --- | --- | --- |
| Gold Validation 러너 | `python -m unittest tests/test_gold_validation_runner.py` | PySpark stub, 로컬 실행 |
| PK dedup | `python -m pytest -q tests/test_gold_validation_pk_dedup.py` | Java 17 + `pyspark==3.5.8` 필요 |
| develop 추가 테스트 | `tests/test_{bronze_lineage_migration, canonical_projection, inference_json_writer, notebook_builtin_resource_sync, schema_extractor_hasher, schema_repository_idempotency, type_inference_rules, type_inference_runner_repository}.py` | 이 문서 작성 중 실행하지 않음 |
| CI | `.github/workflows/gold-validation-pk-dedup.yml` | main 대상 PR에서 PK dedup 테스트만 실행. 위 develop 테스트는 CI에 없음 |

---
- **`main`이 develop보다 129커밋 뒤처져 있다.** 반영 시점과 방식은 `docs/GIT_WORKFLOW.md`를 따른다.
- `AGENTS.md`는 이 문서 2절의 폴더 역할(배포 기준 / 2차 기준 / 개발)에 맞춰 갱신했고, develop의 기존 작업 규칙과 통합했다.
- untracked: `docs/data-team-task-list*.xlsx`, `docs/~$data-team-task-list.xlsx`(엑셀 임시 잠금 파일), `.worktrees/`.
