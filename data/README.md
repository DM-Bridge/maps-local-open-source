# MAPS Fabric Data Pipeline

MAPS 데이터를 Microsoft Fabric에서 수집·검증·변환하는 파이프라인입니다. 개발 기준 브랜치는 `develop`이며, `main`은 운영 배포 승인 전까지 병합하지 않습니다.

## Fabric 폴더 구성

`fabric/` 아래 폴더마다 역할이 다릅니다.

| 폴더 | 역할 | 배포 |
| --- | --- | --- |
| [`fabric/Data_Pipeline_Validation/`](fabric/Data_Pipeline_Validation/) | **배포 기준** (검증된 코드) | 대상 |
| [`fabric/Baseline/`](fabric/Baseline/) | 2차 기준 (Silver → Gold 단계 포함) | 아님 |
| [`fabric/Development_bolyun/`](fabric/Development_bolyun/) | 테스트·개발 진행 중 | 아님 |
| `fabric/Dev_Task/` | 보조 작업 (CopyJob) | 아님 |

### 배포 기준 `Data_Pipeline_Validation`

| 항목 | 역할 |
| --- | --- |
| `001_bronze_load` | Landing CSV를 Bronze Delta 테이블로 적재 |
| `002_schema_management` | Schema Definition 및 File-Schema Mapping 관리 |
| `003_data_type_inference` | 규칙 기반 타입 추론 |
| `004_profiling_run` | 컬럼 프로파일링 (Pipeline 밖에서 별도 실행) |
| `technical_dq` | 기술 DQ·결정적 클렌징 후 파일별 Silver 게시 |
| `PL_BRONZE` | `001` → 파일별 `002` → `003` → `005`(Technical_DQ) 실행 Pipeline |

### 2차 기준 `Baseline`

| 항목 | 역할 |
| --- | --- |
| `00_bronze_load ver3` | Bronze 적재 |
| `01_profiling_run` | 기존 Profiling |
| `02_dq_run` | 데이터 품질 검사 |
| `03_mapping_run` | Silver candidate → Gold candidate 매핑 |
| `04_gold_validation_run` | Gold 검증, PK 중복 보정, quarantine 정리 |
| `PL_BRONZE_LOAD` | Baseline Pipeline |

### Lakehouse

- `LH_MAPS_Bronze`: Bronze 적재 (`bronze_file_{file_id}` 등)
- `LH_MAPS_META`: 스키마 레지스트리, 프로파일, 규칙·DQ 결과 등 메타데이터
- `LH_MAPS_SILVER`: `candidate`, `quarantine`, `silver` 스키마
- `LH_MAPS_GOLD`: `candidate`, `gold`, `quarantine` 스키마

항목별 ID, 모듈별 입출력, 브랜치 현황은 [저장소 현황](docs/repo-status.md)을 봅니다.

## 문서

기능별로 문서를 나눠 관리합니다. README는 시작점과 문서 색인 역할을 하고, 각 기능의 설명과 운영 절차는 개별 문서에 둡니다.

- [저장소 현황](docs/repo-status.md): 폴더 역할, Fabric 항목 ID, 모듈별 입출력, 브랜치 현황
- [Git 협업 규칙](docs/GIT_WORKFLOW.md): 브랜치, 커밋, PR, Fabric 직접 수정 규칙, 모듈 이름 목록
- [Bronze 적재 설계](docs/bronze-load.md): 입력 계약, 파일 ID와 테이블명, 재실행 동작
- [Bronze 적재 데이터 흐름](docs/bronze-load-dataflow.html): 입력·적재 동작, 실패 흐름, 후속 연계 확인 항목
- [Schema Metadata 관리](docs/schema-management.md): Schema Definition, Hash, File-Schema Mapping 및 파일별 Type Inference JSON
- [Type Inference 설계](docs/type-inference.md): 규칙 기반 타입 추론 설계
- [Canonical Staging 적재](docs/canonical-loading.md): 파일별 C1..Cn 변환 및 단일 Staging 적재
- [Profiling v2](docs/profiling.md): 실행 입력, 결과 Delta 테이블, 정책 (`Development_bolyun/004_profiling_blk` 기준 설명)
- [표시용 유형과 값 분포](docs/profiling-display-types.md): URL·URI·식별자·코드·범주 후보, 분포 JSON, 웹 조회, 스키마 전환
- [Data Quality(DQ) 파이프라인](docs/data-quality.md): Fabric 전환 구조, 결과 테이블, 실행 및 검증 사항 (`Baseline/02_dq_run` 기준)

일부 문서는 `Development_bolyun`의 개발본을 기준으로 쓰여 있습니다. 배포 기준 폴더와 이름·경로가 다를 수 있으니 문서 첫머리의 대상 경로를 확인합니다.

## 코드 구성

- `fabric/**/Resources/builtin/`: 각 Notebook이 실행 시 import 하는 모듈 (Notebook Git 설정 `includeResourcesInGit`을 `on`으로 유지해 Notebook과 함께 버전 관리)
- `src/data_pipeline/`: Schema, Canonical, Type Inference 모듈의 Git 기준 소스 ([설명](src/data_pipeline/README.md)). Notebook은 Lakehouse Files의 Python 코드를 import하지 않고, 원본 모듈과 Built-in Resources의 동기화는 `tests/test_notebook_builtin_resource_sync.py`로 확인합니다.
- `tests/`: 단위 테스트

## 작업 규칙

[`AGENTS.md`](AGENTS.md)와 [Git 협업 규칙](docs/GIT_WORKFLOW.md)을 따릅니다. 일반 개발은 `develop`에서 분기한 `{type}/{module}-{desc}` 브랜치에서 진행하고 PR은 `develop`을 대상으로 엽니다.
