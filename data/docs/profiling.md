# Profiling v2

## 범위

이 문서는 `fabric/Development_bolyun/004_profiling_blk.Notebook/`의 MAPS Profiling v2를 설명합니다. `fabric/Baseline/01_profiling_run.Notebook/`의 기존 Baseline Profiling과는 별도 구현입니다.

Profiling은 Bronze 데이터를 변경하지 않고, 한 파일의 모든 업무 컬럼 분석이 성공한 뒤 결과를 한 번에 저장합니다. 코드·범주 후보의 상위 값 분포와 표시용 유형은 [표시용 유형과 값 분포](profiling-display-types.md)에서 다룹니다. Pattern Distribution은 범위에 포함되지 않습니다.

## 실행 입력과 메타데이터

Notebook은 `batch_id`와 `file_id`를 받습니다. Bronze 테이블은 다음 이름으로 조회하고 lineage 값이 두 입력과 일치하는 행만 프로파일링합니다.

```text
LH_MAPS_Bronze__dbo.bronze_file_{file_id에서 하이픈 제거}
```

`__maps_meta_`로 시작하는 시스템 컬럼은 업무 컬럼 비교와 프로파일링에서 제외합니다. Bronze의 업무 컬럼 수·이름·순서는 Schema Definition과 일치해야 합니다.

Inferred Type은 Bronze 물리 타입으로 대신하지 않고 Meta Lakehouse의 메타데이터를 사용합니다.

| 메타데이터 | 테이블 | 사용 방법 |
| --- | --- | --- |
| File-Schema Mapping | `LH_MAPS_META__schema_registry.file_schema_mapping` | `file_id`로 `schema_id` 확인 |
| Schema Definition | `LH_MAPS_META__schema_registry.schema_definition` | 컬럼 수·이름·위치 검증 |
| Type Inference | `LH_MAPS_META__schema_registry.file_type_inference` | `batch_id + file_id + column_position`으로 타입 조회 |

Inference 결과가 누락되거나 컬럼 위치·이름·`schema_id`가 맞지 않거나 `inference_status`가 `SUCCESS`가 아니면 실행을 중단합니다. `UNKNOWN`은 유효한 inferred type이며, 실제 반환 타입을 그대로 프로파일링에 사용합니다.

## 집계 실행 단위

Bronze를 `batch_id + file_id`로 필터링한 같은 DataFrame에서 컬럼 묶음 단위로 집계합니다. 캐시는 사용하지 않습니다.

| 집계 | 쿼리당 컬럼 수 | 내용 |
| --- | --- | --- |
| 통계·적합성 | 10 | 전체·NULL·Empty 건수, 길이·범위, 타입 변환 실패, 의미 타입 건수 |
| 정확한 고유값 | 16 | 행을 `(컬럼 번호, 값)`으로 펼친 뒤 중복을 제거해 셈 (근사 집계 아님) |
| 값별 건수 | 16 | 코드·범주 후보 컬럼만. 후보가 없으면 실행하지 않음 |

실행이 끝나면 Notebook 출력에 `Profiling timing:` 한 줄로 통계·고유값·분포·저장 시간(초)과 분포 대상 컬럼 수가 표시됩니다. 어떤 묶음이 실패하면 해당 묶음의 컬럼 이름과 오류 타입만 보고하고 저장하지 않습니다. 묶음 크기의 근거와 Fabric 검증 방법은 [묶음 집계](profiling-batch-aggregation.md)를 봅니다.

## NULL, Empty, Distinct

- `null_count`: Spark DataFrame에서 실제 NULL인 행 수
- `empty_count`: NULL이 아니면서 문자열로 바꾼 값의 `trim` 결과가 빈 문자열인 행 수. 빈 문자열과 공백만 든 문자열이 대상입니다.
- NULL과 Empty는 서로 중복 집계하지 않습니다.
- Distinct Count는 정확한 고유값 수이며 NULL과 Empty를 제외합니다. 앞뒤 공백이 있는 일반 문자열은 원문 그대로 서로 다른 값으로 비교합니다.
- `valid_count = total_count - null_count - empty_count`
- `distinct_ratio = distinct_count / valid_count`; 유효값이 없으면 NULL입니다. 비율은 소수점 여섯 자리까지 반올림합니다.

### CSV 읽기에서의 빈 필드 처리

현재 Bronze CSV 적재는 `header`, `sep`, `encoding`, `mode`, `inferSchema`를 지정하며 `nullValue`와 `emptyValue`는 지정하지 않습니다. 관찰된 Spark 읽기 결과에서는 따옴표 없는 빈 필드와 `""`가 모두 NULL로 들어왔고, 공백만 든 문자열은 비 NULL Empty로 남았습니다. Bronze 값은 같은 CSV 설정으로 직접 읽은 결과와 일치했습니다.

따라서 Profiling은 CSV 원문에서 따옴표로 감싼 빈 문자열이었는지 복원하지 않습니다. 현재 DQ에서 값 없음 여부만 필요하면 `null_count + empty_count`를 사용합니다. 원문 표기별 구분은 별도 파싱 정책이 필요하며, 현재 정책은 그 구분을 보존하지 않는 것입니다.

## 타입별 통계

| Inferred Type | 기본 통계 | Length | Min/Max Value |
| --- | --- | --- | --- |
| INTEGER | 적용 | NULL | 적용 |
| DECIMAL | 적용 | NULL | 적용 |
| BOOLEAN | 적용 | NULL | NULL |
| DATE | 적용 | NULL | 적용 |
| TIMESTAMP | 적용 | NULL | 적용 |
| STRING | 적용 | 적용 | NULL |
| UNKNOWN | 적용 | 적용 | NULL |

Length는 원본 문자열 표현의 길이로 계산하며 앞뒤 공백을 제거하지 않습니다. NULL과 Empty는 제외하고 Min, Max, Average를 계산합니다. 평균 길이는 소수점 둘째 자리까지 반올림합니다.

Min/Max Value는 inferred type으로 변환한 네이티브 값끼리 비교하고 결과를 STRING으로 저장합니다. INTEGER, DECIMAL, DATE, TIMESTAMP에만 적용합니다. BOOLEAN, STRING, UNKNOWN에는 NULL을 저장합니다. 추론 타입으로 변환할 수 없는 비어 있지 않은 값은 Min/Max에서 제외하고 `type_invalid_count`에 건수를 기록합니다. 컬럼 프로파일은 실패하지 않습니다(`try_cast`, ANSI 설정과 무관).

## 결과 테이블과 재실행

결과 테이블은 `LH_MAPS_META__profiling.column_profile` 하나이며 컬럼당 한 행입니다. 조회 키는 `batch_id + file_id + column_position`입니다. `profiled_at`은 성공한 실행 시각입니다.

| 컬럼 (저장 순서) | 타입 | 의미 |
| --- | --- | --- |
| `batch_id, file_id, schema_id` | STRING | 식별 |
| `column_position, column_name` | INT, STRING | 업무 컬럼 위치(1부터)·이름 |
| `inferred_data_type` | STRING | Type Inference 타입 |
| `total_count, null_count, empty_count` | BIGINT | 전체, NULL, Empty(위 정의) |
| `distinct_count, distinct_ratio` | BIGINT, DOUBLE | 고유값 수·비율 |
| `min_length, max_length, avg_length` | INT, INT, DOUBLE | STRING·UNKNOWN만 |
| `min_value, max_value` | STRING | INTEGER·DECIMAL·DATE·TIMESTAMP만 |
| `profiled_at` | TIMESTAMP | 실행 시각 |
| `type_invalid_count` | BIGINT | 추론 타입으로 변환되지 않는 값. STRING·UNKNOWN은 0 |
| `semantic_type, semantic_status` | STRING | Type Inference 의미 타입 판정. 없으면 NULL |
| `semantic_rule_version` | STRING | 형식 검사에 쓴 규칙 버전. 검사하지 않았으면 NULL |
| `blank_count` | BIGINT | 아래 설명 |
| `standard_count` | BIGINT | 원본이 표준 형식 |
| `normalizable_count` | BIGINT | 원본은 불일치, 클렌징하면 일치 |
| `invalid_count` | BIGINT | 클렌징해도 불일치 |
| `display_type, display_type_reason, display_rule_version` | STRING | [표시용 유형](profiling-display-types.md). 판정 전 행은 NULL |
| `value_distribution_status, value_distribution` | STRING | 분포 상태와 JSON. 원본 값이 들어갈 수 있음 |

형식 적합성은 Bronze **원본 값** 기준입니다.

- 의미 타입 건수는 `CONFIRMED`, `CANDIDATE` 컬럼만 계산하며 `total = null + blank + standard + normalizable + invalid`입니다.
- 검사하지 않은 컬럼은 `semantic_rule_version`과 `standard_count`·`normalizable_count`·`invalid_count`가 NULL입니다. 0은 검사했고 해당 값이 없다는 뜻입니다.
- `empty_count`는 공백 문자(U+0020)만 제거해 판단합니다. `blank_count`는 검사한 컬럼에서는 탭·줄바꿈·전각 공백 등 경계 공백까지 제거해 판단하고, 검사하지 않은 컬럼에서는 `empty_count`와 같은 값입니다.
- `type_invalid_count`(추론 타입 변환 실패)와 `invalid_count`(의미 타입 형식 오류)는 서로 다른 검사입니다.
- 컬럼 추가 전에 저장된 행 중 적합성 값을 옮기지 못한 행은 `type_invalid_count`부터의 8개 컬럼이 NULL입니다.

## 저장과 재실행

Bronze 행이 0건이거나 메타데이터·컬럼 검증 또는 어떤 컬럼 분석이라도 실패하면 저장하지 않습니다. 모든 컬럼의 집계를 마친 뒤 기본 통계와 적합성 결과를 `batch_id + file_id + column_position`으로 1:1 결합합니다. 키 중복·누락, `schema_id` 불일치, 공통 값(`column_name`, `inferred_data_type`, `total_count`, `null_count`, `profiled_at`) 불일치, 건수 규칙 위반이 있으면 쓰기 전에 실패하고 기존 결과가 남습니다.

저장은 `(batch_id, file_id)` 범위를 `replaceWhere`로 교체하는 Delta 커밋 1회입니다. 재실행해도 중복이 없고, 컬럼 구성이 바뀌면 이전 컬럼 행도 함께 사라집니다. 다른 파일·배치의 행은 바뀌지 않습니다. 테이블이 없으면 첫 실행의 커밋 1회가 테이블을 만듭니다. 기존 결과 테이블의 스키마가 다르면 자동으로 삭제·변환하지 않고 실패합니다.

이전의 `column_conformance_profile`은 더 이상 쓰지 않습니다. 기존 환경의 전환 절차와 호환 뷰는 [전환 절차](profiling-unified-table-migration.md)를 봅니다.

## 로컬 테스트

저장소 루트에서 다음 명령으로 Profiling 단위 테스트를 실행합니다.

```bash
python -m unittest tests/test_profiling_display_types.py tests/test_profiling_batch_aggregation.py tests/test_profiling_unified_table.py tests/test_semantic_types.py tests/test_profiling_date_formats.py tests/test_profiling_no_data_inference.py
```

로컬 단위 테스트는 Spark 집계·Delta MERGE·Fabric Notebook 실행을 대체하지 않습니다. 이 통합 동작은 `WS_MAPS_DEV`에서 별도로 확인해야 합니다.
