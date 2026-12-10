# Fabric Data Quality 파이프라인

## 목적

DQ는 Bronze Lakehouse 입력에 CSV 기반 규칙을 적용하고, 규칙별 결과를 META Lakehouse에 기록한 뒤 레코드를 SILVER Lakehouse의 Candidate 또는 Quarantine으로 분기합니다. 이번 구현은 Teams 알림을 제거하고, 실행·배치 식별자를 결과와 두 출력 테이블에서 연결합니다.

## 설계

- CSV `dq_rule_def.csv`가 규칙 원천입니다. Notebook은 META Lakehouse의 Files 루트에서 파일을 읽습니다.
- 규칙 정의는 해시 변경 감지와 버전 스냅샷으로 `LH_MAPS_META__dbo.dq_rule_def`에 추가 저장합니다.
- 활성 규칙에 `CODE_EXISTS`가 있으면 META Files의 `code_master.csv`를 읽어 `CODE_GROUP`, `CODE`를 검증하고 중복을 제거한 뒤 `LH_MAPS_META__dbo.code_master`를 전체 교체합니다.
- Bronze 테이블은 `LH_MAPS_Bronze__dbo.bronze_<source>` 형식입니다. CSV의 기존 `maps_databricks.bronze.<source>` 이름은 동기화 시 Fabric 이름으로 정규화합니다.
- META 결과 테이블은 `LH_MAPS_META.dbo`에 둡니다.
- SILVER Lakehouse는 `candidate`와 `quarantine` 스키마로 구분하고 소스별 테이블을 둡니다. 예: `LH_MAPS_SILVER__candidate.inbound`, `LH_MAPS_SILVER__quarantine.inbound`. 두 스키마는 사전에 존재해야 합니다. 없으면 코드가 생성하지 않고, Silver 테이블 적재 시 Fabric Lakehouse Explorer에서 생성할 위치와 스키마명을 안내하는 오류를 냅니다.

## 실행 흐름

1. Notebook이 Built-in Resources에서 DQ 설정, 엔진, 검증 함수를 불러옵니다.
2. META Lakehouse Files의 CSV를 읽어 필수 컬럼과 규칙 값을 검증하고, 변경된 규칙 버전을 META에 추가합니다.
3. 활성 규칙의 대상 Bronze 테이블을 순회해 DQ 검사와 설정된 cleansing 및 재검증을 수행합니다.
4. 규칙 결과와 cleansing 상세 이력을 META에 append합니다.
5. 각 소스별 입력 배치를 `_dq_run_id`, `_source_batch_id`로 표시해 Candidate/Quarantine에 분기합니다.
6. Candidate와 Quarantine의 배치 행 수 합이 Bronze 입력 행 수와 일치하는지 확인합니다. 출력 행의 run ID도 현재 실행과 일치하는지 검증합니다.

## 결과 및 쓰기 방식

| 위치 | 테이블 | 쓰기 방식 |
| --- | --- | --- |
| META | `dq_rule_def` | 변경 규칙 버전 append |
| META | `dq_result` | append. Notebook의 당일 결과 DELETE는 이번 전환에서 현행 유지 |
| META | `dq_cleansing_detail` | append |
| SILVER / candidate | 소스별 테이블 | 같은 `source_batch_id` 범위 교체 |
| SILVER / quarantine | 소스별 테이블 | 같은 `source_batch_id` 범위 교체 |

각 소스 실행의 `dq_run_id`와 `source_batch_id`는 META DQ 결과 및 Candidate/Quarantine 메타 컬럼에서 연결합니다. 현재 `source_batch_id`는 하루 1배치 전제에 따라 `ingest_date`를 그대로 사용하고, `dq_run_id`는 소스별 DQ 실행마다 새로 발급합니다. Candidate/Quarantine은 같은 `source_batch_id`를 재처리하면 해당 배치 범위만 교체합니다. 입력 분기 적재는 단일 원자 트랜잭션이 아니므로 한쪽 쓰기 후 다른 쓰기가 실패할 수 있습니다. 코드의 건수/run ID 검증은 두 쓰기가 끝난 뒤 불일치를 탐지하지만 부분 실패 데이터를 자동으로 롤백하지는 않습니다.

## 코드 파일 역할

| 파일 | 역할 |
| --- | --- |
| `dq_config.py` | Bronze/META/SILVER 네임스페이스, 스키마 및 DQ 설정 |
| `dq_functions.py` | 규칙별 검증 및 cleansing 함수 |
| `dq_engine.py` | CSV 규칙 동기화·버전 관리, 실행, META/SILVER 저장 및 출력 일관성 검사 |
| `notebook-content.py` | CSV 경로 구성, 규칙 동기화, 소스별 실행 및 당일 dq_result 초기화 |

## 보류 및 검증 필요

- `code_mapping`은 `CLN-VAL-003`이 비활성이라 전환 범위에서 사용하지 않습니다.
- `code_master.csv`는 활성 CSV에 `CODE_EXISTS` 규칙이 있을 때만 동기화합니다. 파일에 `code_group`, `code` 컬럼이 있어야 하며(헤더 대소문자는 구분하지 않음), 해당 파일 전체 스냅샷으로 Delta 테이블을 교체합니다. 코드 규칙이 없으면 파일을 읽지 않습니다.
- META CSV 파일 경로는 `Files/dq_rule_def.csv`로 연결했습니다. 다른 위치를 택하면 Notebook의 `RULE_CSV`를 변경해야 합니다.
- `dq_result` 당일 DELETE는 보존했습니다. 엔진의 append 이력 정책과 충돌할 수 있어 별도 검토가 필요합니다.
- Fabric 환경에서 DQ Notebook 실행 검증을 완료했습니다. `candidate`/`quarantine` 스키마가 없는 경우 자동 생성하지 않으며, 오류 안내에 따라 `LH_MAPS_SILVER`의 Tables 아래에서 해당 스키마를 만든 뒤 재실행해야 합니다.
- 부분 실패의 자동 복구나 실행 상태 테이블은 이번 구현에 추가하지 않았습니다.

## 실행 전 확인

- `LH_MAPS_Bronze`, `LH_MAPS_META`, `LH_MAPS_SILVER`가 같은 workspace의 Notebook에 연결되어야 합니다.
- META Files 루트에 전체 규칙 스냅샷 `dq_rule_def.csv`를 둡니다. 활성 `CODE_EXISTS` 규칙이 있으면 `code_master.csv`도 같은 위치에 둡니다.
- SILVER Lakehouse에서 schemas가 활성화되고 `candidate`, `quarantine` 스키마에 테이블을 생성·갱신할 권한이 있어야 합니다.
- META 결과 테이블에 규칙 이력과 결과를 append할 권한이 필요합니다.
- 실행 후 점검이 필요할 때는 META와 SILVER 출력 간 `dq_run_id`, `source_batch_id` 연결 및 Candidate/Quarantine 건수 합계를 확인합니다.
