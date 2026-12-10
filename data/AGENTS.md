# AGENTS.md

MAPS 데이터를 Microsoft Fabric에서 Bronze → Profiling → DQ → Mapping(Silver) → Gold 검증 순으로 처리하는 파이프라인. 기능 설명은 `README.md`, `docs/`를 본다. 저장소·Fabric 항목 현황과 ID 대응표는 `docs/repo-status.md`.

> 이 문서의 경로는 **`develop` 브랜치 기준**이다. `main`(`71fb582`, 11/05 이후 정지)은 노트북이 `fabric/` 직하에 있는 이전 구조이므로 아래 경로와 다르다. 작업 전 `git branch --show-current`로 브랜치를 확인한다.

## 작업 규칙 (`develop` 기준)

- 작업 전 저장소 상태와 최신 `develop`을 확인하고, 팀원의 일반 개발은 `develop`에서 분기한 `{type}/{module}-{desc}` 브랜치(소문자, 모듈은 `_`·설명은 `-` 구분, 예: `fix/bronze_load-csv-delimiter`)에서 진행한다. 병합한 브랜치는 재사용하지 않는다.
- 변경에 맞는 단위 테스트를 수행하고, PR 전에 결과를 확인한다. 통합 테스트는 `WS_MAPS_DEV`에서 수행한다.
- 팀원은 PR을 `develop` 대상으로 열고 PR 템플릿을 채운다. 팀원 PR은 팀원 협의 후 `uuhlynn-oss`가 최종 승인하고 병합한다. `uuhlynn-oss` 본인 PR은 셀프 병합할 수 있으며, 다른 팀원 담당 모듈이나 영향이 큰 변경은 해당 팀원 리뷰를 먼저 받는다. 병합된 브랜치는 자동 삭제된다.
- 충돌이나 다른 사람의 미커밋 변경이 있으면 임의로 덮어쓰지 말고 담당자와 먼저 조율한다.
- `uuhlynn-oss`는 작업 브랜치·PR 없이 `develop`에 직접 커밋·Push할 수 있다(경로 제한 없음). 커밋 전 단위 테스트를 수행하고 다른 사람의 미커밋·진행 중 변경을 덮어쓰지 않는다. 다른 팀원은 작업 브랜치와 PR 절차를 따르며, Fabric에서 직접 변경한 경우에만 `develop` 직접 커밋을 허용한다. Fabric 직접 변경 커밋 메시지는 `type(module): fabric - description` 형식(Fabric 기본 메시지 사용 금지)이다.
- 커밋 메시지와 PR 제목은 `type(module): description` 형식이며 `module`은 `docs/GIT_WORKFLOW.md`의 모듈 이름 목록에서 고른다.
- 운영 배포가 승인되기 전에는 `main`에 병합하지 않는다.
- 자세한 팀 규칙은 [`docs/GIT_WORKFLOW.md`](docs/GIT_WORKFLOW.md)를 따른다.

## Fabric 항목 위치

모든 Fabric 항목은 `fabric/` 아래 폴더별로 나뉜다. 노트북 본문은 `<이름>.Notebook/notebook-content.py`, 실제 로직은 `<이름>.Notebook/Resources/builtin/`.

### 폴더 역할

| 폴더 | 역할 | 배포 |
| --- | --- | --- |
| `fabric/Data_Pipeline_Validation/` | **배포 기준** (검증된 코드) | **대상** |
| `fabric/Baseline/` | 2차 기준 (main 시점 01~04 + 이전 Bronze) | 아님 |
| `fabric/Development_bolyun/` | 테스트·개발 진행 중 | 아님 |

배포·운영 관련 변경은 `Data_Pipeline_Validation`을 기준으로 한다. `Baseline`과 `Development_bolyun`을 배포 기준으로 취급하지 않는다. 항목별 ID와 모듈 입출력은 `docs/repo-status.md`.

### `fabric/Data_Pipeline_Validation/` — 배포 기준

| 노트북 | 역할 | 주요 모듈 (`Resources/builtin/`) |
| --- | --- | --- |
| `001_bronze_load` | CSV → Bronze 적재 | `bronze_load/{settings,ingest}.py` |
| `002_schema_management` | 스키마 정의·파일 매핑 | `common/`, `schema_management/` |
| `003_data_type_inference` | 규칙 기반 타입 추론 | `common/`, `type_inference/` |
| `technical_dq` | 기술 DQ·결정적 클렌징 후 파일별 Silver 게시 | `dq/{dq_config,dq_orchestrator,dq_repository,dq_runner,technical_rules,spark_worker_functions}.py` |
| `004_profiling_run` | 컬럼 프로파일링 (파이프라인 밖, 별도 실행) | `profiling/{profiling_functions,profiling_repository,profiling_runner}.py` |

DataPipeline `PL_BRONZE`: `001` → (파일별) `002` → `003` → `005`(Technical_DQ). 결과 테이블은 `LH_MAPS_Bronze.dbo.bronze_file_{file_id}`, `LH_MAPS_META.schema_registry.*`, `LH_MAPS_META.profiling.column_profile`이다.

### `fabric/Baseline/` — 2차 기준 (배포 대상 아님)

| 노트북 | 역할 | 주요 모듈 (`Resources/builtin/`) |
| --- | --- | --- |
| `00_bronze_load ver3` | 소스 → Bronze 적재 | `bronze_load/settings.py`, `bronze_load/ingest.py` |
| `01_profiling_run` | 프로파일링 | `profiling_config`, `profiling_functions`, `profiling_runner`, `integrated_profiling_builder` |
| `02_dq_run` | 데이터 품질 검사 | `dq_config`, `dq_engine`, `dq_functions` |
| `03_mapping_run` | Silver candidate 매핑 | `mapping_config`, `mapping_engine`, `mapping_orchestrator` |
| `04_gold_validation_run` | Gold 검증·PK 중복 보정·quarantine 정리 | `gold_validation_config`, `gold_validation_runner` (+ `mapping_config`, `mapping_orchestrator` 사본) |

DataPipeline `PL_BRONZE_LOAD`(`027393cc-...`)도 이 폴더에 있다. 현재 이 파이프라인은 `Baseline`의 `00_bronze_load ver3`가 아니라 `Development_bolyun`의 `00_bronze_load Copy_blk`를 호출한다.

### `fabric/Development_bolyun/` — 테스트·개발 진행 중 (배포 대상 아님)

`001_schema_management_blk`, `002_canonical_loading_blk`, `003_type_inference_blk`, `004_profiling_blk`, `005_dq_run_blk`, `00_bronze_load Copy_blk`(Bronze 적재 개발본, `bronze_load/` 모듈), 테스트 파이프라인 `PL_BRONZE_LOAD Test`, `PL_SILVER Test1.0`. 노트북 로직은 `src/data_pipeline/{schema_management,canonical_loading,type_inference,common}/` 패키지와 리소스 사본이 짝을 이룬다 (동기화는 `tests/test_notebook_builtin_resource_sync.py`가 검증).

### 그 외

- Lakehouse: `fabric/LH_MAPS_{Bronze,META,SILVER,GOLD}.Lakehouse/`
- CopyJob: `fabric/Dev_Task/from_silvercandidate_to_silver.CopyJob/`
- 항목별 logicalId·실제 ID는 `docs/repo-status.md` 참고. 폴더 이름에 공백이 있는 항목이 있으니 경로를 따옴표로 감싼다.

## 모듈 규칙

- `Baseline` 01~04 노트북은 `builtin` 폴더를 `sys.path`에 넣고 모듈을 평면 import 한다 (`import dq_engine`). `Data_Pipeline_Validation`과 00은 `bronze_load`, `schema_management`, `type_inference`, `profiling` 같은 패키지 import.
- `04`의 `mapping_config.py`, `mapping_orchestrator.py`는 `03`과 같은 파일의 사본이다. 한쪽을 고치면 다른 쪽도 맞춘다.
- `notebook-content.py`, `.platform`, `notebook-settings.json`은 Fabric Git 연동 형식이므로 구조(`# META`, `# CELL` 주석 등)를 깨지 않는다.
- 항목 ID가 두 종류다: `.platform`의 `logicalId`(Git 연동용)와 노트북 META의 `default_lakehouse`(워크스페이스 실제 ID). 혼동하지 않는다.

## 테스트

테스트는 `tests/`에 있고 `fabric/Baseline/04_gold_validation_run.Notebook/Resources/builtin` 경로를 직접 `sys.path`에 추가해 import 한다.

```bash
# PySpark 없이 실행 가능 (pyspark를 stub 처리)
python -m unittest tests/test_gold_validation_runner.py

# 로컬 Spark 필요: Java 17 + pip install pytest pyspark==3.5.8
python -m pytest -q tests/test_gold_validation_pk_dedup.py
```

CI(`.github/workflows/gold-validation-pk-dedup.yml`)는 main 대상 PR에서 Python 3.11 + PySpark 3.5.8로 PK dedup 테스트만 돌린다. develop에서 추가된 테스트(type inference, schema, 리소스 동기화 등)는 CI에 포함되어 있지 않으므로 로컬에서 실행한다.
