# Schema Metadata 관리 명세

## 1. 목적

Bronze 파일별 Delta Table에서 업무 컬럼 구조를 추출하고, 구조가 동일한 파일은 같은 Schema Definition을 재사용한다. 파일과 스키마의 연결은 별도 Mapping 테이블로 관리한다.

- Bronze 원본 데이터와 Schema Metadata를 분리한다.
- Schema Definition은 구조 식별값을 기준으로 재사용하며 생성 이후 변경하지 않는다.
- 파일별 최신 Schema 연결은 File-Schema Mapping에서 관리한다.
- Delta Table을 기준 데이터로 사용하고 JSON은 참조용 Snapshot으로 생성한다.

## 2. 저장 위치 및 테이블

| 구분 | Lakehouse | 테이블 / 경로 |
|---|---|---|
| Schema Definition | `LH_MAPS_META` | `schema_registry.schema_definition` |
| File-Schema Mapping | `LH_MAPS_META` | `schema_registry.file_schema_mapping` |
| File Schema JSON | `LH_MAPS_META` | `Files/schemas/{batch_id}/{file_id}.json` (Type Inference 단계에서 생성) |

Notebook의 기본 Lakehouse는 `LH_MAPS_Bronze`로 둔다. Bronze 입력은 `LH_MAPS_Bronze.dbo`에서 읽고, 스키마 관리 테이블은 `LH_MAPS_META__schema_registry`에 명시적으로 저장한다.

Python 실행 코드는 Schema Management Notebook의 `Resources/builtin`에 포함한다. Notebook은 `notebookutils.nbResPath`로 Built-in Resources 경로를 확인하고, 해당 리소스 경로를 Python import 경로에 추가한다. Python 코드를 `LH_MAPS_META/Files/sources`에 별도 배포하지 않는다.

## 3. Schema Definition

하나의 스키마는 컬럼마다 한 행을 갖는다.

| 컬럼 | 형식 | 설명 |
|---|---|---|
| `schema_id` | STRING | 스키마 식별자(UUID) |
| `schema_hash` | STRING | 컬럼 구조 SHA-256 |
| `column_count` | INT | 해당 스키마의 전체 컬럼 수 |
| `column_position` | INT | 원본 컬럼 순서(1부터 시작) |
| `column_name` | STRING | 원본 컬럼명 |
| `source_data_type` | STRING | Bronze 원본 컬럼 타입 |
| `nullable` | BOOLEAN | 원본 스키마의 nullable 정보 |
| `created_at` | TIMESTAMP | 스키마 정의 최초 생성 시각(UTC) |

같은 `schema_hash`를 가진 스키마가 있으면 테이블에 저장된 기존 `schema_id`를 반환한다. 따라서 기존 UUIDv4 등록값도 그대로 유지된다. 신규 구조는 `schema_hash`와 고정 namespace를 사용한 UUIDv5를 발급하고 컬럼별 행을 추가한다. 생성된 Schema Definition 행은 수정하지 않는다.

신규 등록은 `txnAppId=maps-schema-definition:{schema_hash}`, `txnVersion=0`을 사용하는 Delta idempotent append로 기록한다. 같은 해시의 동시 실행은 같은 UUIDv5와 같은 Delta transaction key를 사용하므로, Delta가 이미 커밋한 동일 transaction 재시도는 다시 행을 추가하지 않는다. UUIDv5는 논리적 ID를 일관되게 만들고 Delta transaction key는 재시도된 물리 쓰기의 중복 반영을 억제한다. Delta `MERGE`나 일반 append 자체가 `schema_hash` 유일성을 보장한다고 가정하지 않는다.

## 4. Schema Hash 기준

Hash 입력은 업무 컬럼을 원본 순서대로 정렬한 다음 컬럼별 아래 항목으로 구성한다.

1. `column_position`
2. `column_name`
3. `source_data_type`

구성한 구조를 UTF-8 JSON으로 직렬화하고 SHA-256을 적용한다. JSON 직렬화는 공백 없이 고정된 규칙을 사용한다.

- 컬럼 순서가 바뀌면 Hash가 달라진다.
- 컬럼명이 바뀌면 Hash가 달라진다.
- 원본 타입이 바뀌면 Hash가 달라진다.
- `nullable` 변경은 현재 Hash에 반영하지 않는다.
- Bronze 시스템 컬럼(`__maps_meta_*`)은 Hash 대상에서 제외한다.

현재 Bronze CSV 적재는 타입 추론을 끄기 때문에 원본 컬럼 타입은 대부분 STRING으로 기록된다. 실제 값 기반 추정 타입 및 Target 타입은 Profiling과 Mapping 단계에서 별도로 다룬다.

## 5. File-Schema Mapping

파일 하나는 하나의 Schema Definition에 연결한다.

| 컬럼 | 형식 | 설명 |
|---|---|---|
| `file_id` | STRING | Bronze 파일 식별자 |
| `schema_id` | STRING | 연결된 Schema Definition ID |
| `schema_hash` | STRING | 연결 시 확인한 Schema Hash |
| `mapped_at` | TIMESTAMP | 연결 갱신 시각(UTC) |

`file_id`를 MERGE 키로 사용한다. 동일 파일이 재처리되면 매핑을 갱신하고, 신규 파일이면 행을 추가한다. 매핑 결과가 0건 또는 1건을 초과하면 후속 처리를 중단한다.

## 6. Type Inference JSON 산출물

Schema Management 단계는 JSON을 생성하지 않는다. File-Schema Mapping과 Schema Definition은 Type Inference가 파일별 JSON을 생성할 때 Delta에서 직접 조회하는 원천 데이터다.

파일별 JSON 구조는 [Type Inference 문서](type-inference.md#11-파일별-통합-json)를 따른다.

## 7. 처리 순서

1. Bronze 테이블에서 `file_id`에 해당하는 행과 스키마를 읽는다.
2. 시스템 컬럼을 제외하고 원본 컬럼 순서대로 Schema 정보를 추출한다.
3. Schema Hash를 생성한다.
4. Hash가 존재하면 기존 `schema_id`를 재사용하고, 없으면 Schema Definition을 생성한다.
5. `file_id`와 `schema_id`의 매핑을 MERGE한다.
6. 저장 결과를 재조회하여 검증한다.

## 8. 운영 전제 및 검증 항목

- Canonical Staging을 단일 테이블로 재사용하므로 파일 단위 전체 파이프라인은 순차 실행한다.
- 동일 코드 버전을 사용하는 Schema Management 실행은 같은 해시의 신규 정의를 멱등하게 기록한다. 배포 중 구버전 writer가 동시에 실행되면 구버전의 임의 UUID와 신규 UUIDv5가 함께 기록될 수 있으므로, Schema Management Notebook을 갱신할 때 구버전 실행을 먼저 종료한다.
- Delta idempotent transaction은 같은 `txnAppId`/`txnVersion`으로 재시도한 동일 쓰기를 중복 반영하지 않는다. 서로 다른 schema hash의 동시 Delta 커밋은 일반 Delta 동시성 제어를 따르며, 충돌로 실패한 실행은 재시도해야 한다.
- 기존에 동일 `schema_hash`로 여러 `schema_id`가 저장된 데이터는 자동 병합하거나 삭제하지 않는다. 저장소 조회 시 해당 상태를 오류로 드러내므로 운영 데이터 정리는 별도 검토가 필요하다.
- Schema Definition 및 File-Schema Mapping은 `LH_MAPS_META__schema_registry`에 저장한다. 파일별 JSON은 Type Inference 단계가 `LH_MAPS_META/Files/schemas/{batch_id}/{file_id}.json`에 저장한다.
- Schema Management Python 모듈은 Notebook Built-in Resources로 Git에서 버전 관리한다. Notebook 설정의 `includeResourcesInGit`은 `on`으로 유지한다.
- Meta Lakehouse의 `Files/sources/data_pipeline`에 남아 있는 기존 Python 파일은 이 구조에서 참조하지 않는다. 별도 정리 전까지 파일 자체는 삭제하지 않는다.
- Notebook 시작 시 `CREATE SCHEMA IF NOT EXISTS`로 `LH_MAPS_META__schema_registry`를 생성한다. Meta/Bronze/Silver 접근 권한을 확인하며, Notebook 기본 Lakehouse는 `LH_MAPS_Bronze`이다.
