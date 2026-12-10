# Canonical Staging 적재 명세

## 1. 목적

파일마다 서로 다른 Bronze 스키마를 하나의 공통 Canonical 구조로 변환한다. Canonical은 현재 처리 중인 파일의 데이터만 보유하는 단일 Delta 테이블이다.

## 2. 저장 위치

| 구분 | Lakehouse | 테이블 |
|---|---|---|
| 입력 | `LH_MAPS_Bronze` | `dbo.bronze_file_{file_id}` |
| File-Schema Mapping | `LH_MAPS_META` | `schema_registry.file_schema_mapping` |
| Schema Definition | `LH_MAPS_META` | `schema_registry.schema_definition` |
| 출력 | `LH_MAPS_SILVER` | `dbo.canonical_staging` |

Canonical Loading Notebook은 `LH_MAPS_Bronze`를 기본 Lakehouse로 사용한다. Metadata 및 Silver 테이블은 연결된 Lakehouse의 명시적 네임스페이스로 참조한다. Python 실행 모듈은 해당 Notebook의 `Resources/builtin`에 포함하고, `notebookutils.nbResPath`를 통해 로딩한다. `LH_MAPS_META/Files/sources`의 Python 파일은 사용하지 않는다.

## 3. 변환 규칙

1. `file_id`로 File-Schema Mapping에서 `schema_id`를 조회한다.
2. Schema Definition을 `column_position` 오름차순으로 읽는다.
3. Bronze에서 `__maps_meta_*` 시스템 컬럼을 제외한다.
4. Schema Definition의 컬럼 순서를 기준으로 업무 컬럼을 선택한다.
5. 업무 컬럼을 `C1`, `C2`, ..., `Cn`으로 이름 변경한다.
6. Bronze의 업무 컬럼과 Schema Definition이 다르면 적재 전에 실패시킨다.

Canonical에는 원본 컬럼명이나 Bronze 시스템 컬럼을 포함하지 않는다. 원본 컬럼의 의미는 Schema Definition과 File-Schema Mapping을 통해 추적한다.

## 4. 적재 정책

- 테이블명은 항상 `canonical_staging` 하나를 사용한다.
- `mode("overwrite")`와 `option("overwriteSchema", "true")`로 데이터와 스키마를 함께 교체한다.
- DROP+CREATE는 사용하지 않는다.
- 파일별 전체 파이프라인이 성공한 뒤 별도 Cleanup 단계에서 테이블을 정리한다.
- 실패한 파일의 Canonical 데이터는 원인 분석과 재처리를 위해 유지한다.

## 5. 동시성 및 오케스트레이션

Canonical Staging은 단일 테이블이므로 파일별 처리는 병렬 실행하지 않는다. Bronze 적재가 반환한 `file_ids`를 순차 ForEach로 처리하며, 각 파일은 Schema Management 성공 후 Canonical Loading을 실행한다. Profiling, DQ, Mapping, Gold 및 Cleanup도 동일한 파일 반복 범위 안에서 순서대로 연결한다.

## 6. 검증 기준

- File-Schema Mapping이 정확히 한 건 조회된다.
- Schema Definition의 컬럼 위치가 1부터 연속된다.
- Bronze 업무 컬럼과 Schema Definition 컬럼이 정확히 일치한다.
- Canonical 출력 컬럼이 `C1..Cn` 순서인지 확인한다.
- 적재 전후 행 수가 일치하는지 확인한다.
- 스키마가 다른 파일을 연속 처리했을 때 Canonical 테이블 스키마가 정상 교체되는지 Fabric에서 검증한다.
