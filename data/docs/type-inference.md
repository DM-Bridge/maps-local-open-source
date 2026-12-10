# MAPS Rule-based Type Inference 설계서

- 문서 버전: v1.0
- 기준 브랜치: `develop`
- 상태: 설계 확정
- 작업 브랜치: `feat/type-inference`

## 1. 목적 및 범위

MAPS Bronze Layer는 원본 데이터 표현을 보존하기 위해 CSV 컬럼을 STRING으로 적재한다. 후속 Profiling, DQ, AI Mapping은 컬럼의 실제 데이터 타입 특성을 알아야 하므로 Bronze 적재 및 Schema Management 이후 샘플 기반 Rule-based Type Inference를 수행한다.

Type Inference는 전체 데이터의 타입 무결성을 보증하지 않는다. 파일별 Bronze 데이터의 샘플을 분석해 대표 타입을 추론하고, 결과를 배치·파일·컬럼 단위로 관리하는 기능이다.

### 1.1 포함 범위

- 샘플 기반 BOOLEAN, TIMESTAMP, DATE, INTEGER, DECIMAL, STRING, UNKNOWN 판정
- 파일별·배치별 추론 결과를 Delta 테이블에 저장
- 동일 배치 재실행 시 MERGE Upsert
- Profiling, DQ, AI Mapping이 사용하는 공통 조회 함수
- Fabric Notebook 실행 및 Built-in Resources 동기화

### 1.2 제외 범위

- Bronze 원본 데이터 및 Bronze 테이블 스키마 변경
- Schema Definition, Schema Hash, Schema ID 정책 변경
- Profiling 통계 산출 및 DQ 규칙 실행 자체
- AI Mapping 알고리즘 변경
- 별도 웹서비스 및 조회 UI

## 2. 핵심 설계 원칙

| 구분 | 관리 대상 | 저장 방식 |
|---|---|---|
| Bronze Data | 원본 컬럼 데이터 | Bronze Delta Table |
| Schema Definition | 공통 컬럼 구조 | 기존 Delta Table |
| File Schema Metadata | AI가 한 번에 참조하는 배치·파일별 통합 정보 | 파일별 JSON |
| File Type Inference | 파일·배치별 컬럼 타입 추론 결과 | Delta Table 및 파일별 JSON |

1. `source_data_type`은 Bronze의 물리 타입이며 기존 Schema Definition에 유지한다.
2. `inferred_data_type`은 실제 파일 샘플에서 추론하므로 Schema Definition에 추가하지 않는다.
3. Schema Definition의 불변성, Schema Hash 입력, Schema ID 재사용 정책을 변경하지 않는다.
4. 통합 JSON은 Schema Definition과 동일 파일의 Type Inference 결과를 컬럼 위치 기준으로 결합한다.
5. Type Inference 결과는 `batch_id + file_id + column_position` 단위로 누적 관리한다.
6. Profiling, DQ, AI Mapping은 동일한 추론 결과를 공통 조회 인터페이스로 사용한다.
7. 추론 결과는 타입 힌트다. 실제 전체 데이터의 적합성 검증은 DQ가 수행한다.

## 3. 전체 처리 흐름

```text
Landing
  |
  v
Bronze Ingestion
  |
  v
Schema Management
  |-- Schema Definition (Delta)
  |-- File-Schema Mapping
  |
  v
Type Inference
  |
  |-- file_type_inference (Delta)
  |-- Files/schemas/{batch_id}/{file_id}.json
  |
  +-------------------+-------------------+
  |                   |                   |
  v                   v                   v
Profiling             DQ               AI Mapping
  |                   |                   |
  v                   v                   v
Profiling 결과     DQ 결과          Mapping 추천/실행
```

실행 순서는 Bronze Ingestion → Schema Management → Type Inference → Profiling 및 DQ → 이후 Mapping 단계다. Type Inference는 Delta 저장 결과를 검증한 뒤 파일별 통합 JSON을 생성한다. 파이프라인은 JSON을 입력으로 사용하지 않으며, JSON은 AI 소비용 산출물이다.

## 4. File Type Inference Delta 테이블

### 4.1 테이블 정보

| 항목 | 내용 |
|---|---|
| Lakehouse | `LH_MAPS_META` |
| Schema | `schema_registry` |
| Table | `file_type_inference` |
| 정규화된 이름 | `LH_MAPS_META__schema_registry.file_type_inference` |
| 저장 형식 | Delta |
| 관리 단위 | 배치별·파일별·컬럼별 |
| 논리적 Upsert Key | `batch_id + file_id + column_position` |

### 4.2 컬럼 정의

| 컬럼명 | 타입 | 설명 |
|---|---|---|
| `batch_id` | STRING | 적재 배치 식별자 |
| `file_id` | STRING | 파일 식별자 |
| `schema_id` | STRING | 공통 Schema Definition 참조 |
| `column_position` | INT | 컬럼 순서 |
| `column_name` | STRING | 원본 컬럼명 |
| `source_data_type` | STRING | Bronze 물리 데이터 타입 |
| `inferred_data_type` | STRING | 샘플 기반 추론 결과 |
| `inference_status` | STRING | SUCCESS, NO_DATA, UNKNOWN, ERROR |
| `inference_method` | STRING | 초기값 `RULE_BASED_SAMPLE` |
| `inference_reason` | STRING | 대표 판정 근거 코드 |
| `sample_count` | BIGINT | 해당 컬럼에서 판정에 사용한 유효 샘플 수 |
| `sample_fraction` | DOUBLE | 설정된 샘플 비율 |
| `sample_seed` | INT | 샘플링 Seed |
| `inferred_at` | TIMESTAMP | 추론 실행 시각 |

`sample_count`는 공통 샘플 DataFrame의 전체 행 수가 아니라 해당 컬럼에서 NULL 및 빈 문자열을 제외한 판정 대상 값의 수다.

### 4.3 추론 타입

| 타입 | 설명 |
|---|---|
| BOOLEAN | 논리형 |
| TIMESTAMP | 날짜 및 시간 |
| DATE | 날짜 |
| INTEGER | 정수 |
| DECIMAL | 고정 소수점 숫자 |
| STRING | 문자열 또는 혼합 표현 |
| UNKNOWN | 판정 가능한 유효 샘플 없음 |

### 4.4 상태 정의

| 상태 | 설명 |
|---|---|
| SUCCESS | 정상적으로 타입 판정 완료. STRING도 정상 판정 결과다. |
| NO_DATA | NULL/빈 문자열 제외 후 유효 샘플이 없음 |
| ERROR | 컬럼 추론 중 예외가 발생해 결과를 생성하지 못함 |

ERROR의 경우 `inferred_data_type=UNKNOWN`, `inference_reason=INFERENCE_ERROR`로 저장한다. 오류 상세 메시지는 실행 로그에 남기며 테이블에 민감한 원문 값을 저장하지 않는다.

## 5. 샘플링 정책

| 항목 | 초기 정책 |
|---|---|
| API | Spark `DataFrame.sample()` |
| Fraction | 0.1 (10%) |
| withReplacement | False |
| Seed | 42 |
| 최대 샘플 행 수 | 10,000 (Driver 메모리 보호 상한) |
| 전체 행 수 사전 Count | 수행하지 않음 |
| 컬럼별 별도 샘플링 | 수행하지 않음 |
| 샘플 재사용 | 동일 샘플 DataFrame을 모든 컬럼에 재사용 |

```python
sample_df = bronze_df.sample(
    withReplacement=False,
    fraction=0.1,
    seed=42,
)
```

Spark `sample()`은 정확히 10%의 행을 보장하지 않는다. 실제 샘플 행 수는 근사치이며 소량 데이터에서는 0행일 수 있다. 샘플 DataFrame은 최대 10,000행으로 제한한 뒤 한 번의 Spark Action으로 수집한다. 따라서 각 컬럼의 `sample_count`는 해당 상한 내 실제 판정에 사용된 유효값 수다. Seed는 동일 입력 및 실행 조건에서 재현성을 높이지만, 데이터나 파티션/실행 조건이 달라져도 동일 행이 선택됨을 보장하지 않는다.

샘플 비율과 Seed는 초기 기본값이며 설정으로 관리한다. 모든 컬럼은 동일한 샘플 행 집합을 기준으로 판정한다. 컬럼의 유효 샘플이 0건이면(샘플 0행 포함) 그 컬럼에 한해 같은 파일·배치의 해당 컬럼 전체에서 NULL/공백이 아닌 값을 한 번의 분산 집계로 확인한다. 값이 있으면 seed 기반 해시가 가장 작은 값 1개를 표본으로 삼아 일반 샘플과 같은 정제·판정 규칙으로 추론하며, 이때 `sample_count=1`, `inference_method=RULE_BASED_FALLBACK_SAMPLE`, `sample_fraction=1/파일 행 수`로 기록한다. 전체 컬럼에도 값이 없을 때만 UNKNOWN/NO_DATA(NO_VALID_SAMPLE)로 처리한다. 일반 샘플에 유효 값이 있는 컬럼은 전체 스캔하지 않는다.

## 6. 공통 전처리 및 판정 원칙

컬럼별 샘플 값에 다음 전처리를 적용한다.

1. NULL 값 제외
2. 빈 문자열 및 공백만 있는 값 제외
3. 판정용 문자열의 앞뒤 공백 제거
4. 원본 Bronze 값은 변경하지 않음
5. 유효 샘플이 없으면 UNKNOWN/NO_DATA

모든 유효 샘플을 동일 후보 타입으로 안전하게 해석할 수 있어야 해당 타입으로 판정한다. 일부 값만 변환 가능한 경우 해당 타입으로 확정하지 않는다.

### 6.1 판정 순서

1. BOOLEAN
2. TIMESTAMP
3. DATE
4. 선행 0 보존 대상 확인
5. INTEGER
6. DECIMAL
7. STRING

날짜/시간 후보를 숫자보다 먼저 검사하여 `20261117`처럼 YYYYMMDD로 해석 가능한 값을 단순 정수로 오판하지 않도록 한다. 후보 타입의 모든 유효 샘플 검증이 실패하면 STRING으로 판정한다.

## 7. 타입별 구체적인 추론 규칙

### 7.1 BOOLEAN

허용 문자열을 앞뒤 공백 제거 및 대소문자 무시 방식으로 비교한다.

| True 후보 | False 후보 |
|---|---|
| true | false |
| t | f |
| yes | no |
| y | n |

- 모든 유효 샘플이 허용 목록에 속하면 BOOLEAN.
- 숫자 `0`, `1`은 BOOLEAN으로 자동 판정하지 않고 숫자형으로 처리한다.
- `true, 1`처럼 허용 표현과 숫자가 섞이면 BOOLEAN이 아니며 다음 후보를 검사한다. 숫자와 논리값을 공통 숫자 타입으로 해석하지 못하므로 최종 STRING이다.

### 7.2 TIMESTAMP

날짜와 시간 정보가 모두 포함된 문자열을 검사한다. 초기 허용 형식은 다음과 같다.

| 형식 | 예시 |
|---|---|
| ISO 8601 | `2026-11-17T09:30:00` |
| 날짜와 시간 | `2026-11-17 09:30:00` |
| 소수 초 포함 | `2026-11-17 09:30:00.123` |
| UTC 표기 | `2026-11-17T00:30:00Z` |
| Offset 표기 | `2026-11-17T09:30:00+09:00` |

- 명시적으로 지원하는 형식 중 하나로 모든 유효 샘플을 엄격하게 파싱할 수 있어야 TIMESTAMP.
- 날짜만 있는 값은 TIMESTAMP가 아니라 DATE 후보로 넘긴다.
- 시간대가 없는 값에 임의의 시간대를 부여하지 않는다.
- 시간대가 있는 값은 원래 offset 의미를 보존할 수 있는 파서로 검증한다.
- 잘못된 날짜·시간 값이 하나라도 있으면 해당 컬럼 전체를 TIMESTAMP로 판정하지 않는다.

### 7.3 DATE

초기 허용 형식:

| 형식 | 예시 |
|---|---|
| YYYY-MM-DD | `2026-11-17` |
| YYYY/MM/DD | `2026/11/17` |
| YYYY.MM.DD | `2026.11.17` |
| YYYYMMDD | `20261117` |

- 지정 형식으로 모든 유효 샘플을 엄격하게 파싱할 수 있어야 DATE.
- 윤년 및 월별 일수 등 실제 달력 유효성을 검사한다.
- `2026-02-30`처럼 존재하지 않는 날짜는 DATE로 판정하지 않는다.
- 날짜와 시간 정보가 함께 있으면 TIMESTAMP 후보를 우선한다.

### 7.4 INTEGER

정수 문자열을 검사한다.

허용 예시: `100`, `-100`, `+100`, `0`.

- 모든 유효 샘플이 정수 문법에 부합해야 한다.
- 정수 변환 시 값 손실이 없어야 한다.
- 정수 범위는 Spark Long 범위(64-bit signed integer)를 기본으로 한다.
- 범위를 초과하면 INTEGER가 아니다. DECIMAL 조건을 만족하면 DECIMAL, 그렇지 않으면 STRING.
- 선행 0 보존 정책에 해당하는 값은 INTEGER로 판정하지 않는다.

### 7.5 DECIMAL

고정 소수점 숫자 문자열을 검사한다.

허용 예시: `100.25`, `-3.14`, `+12.50`. 정수와 소수 표현의 혼합도 DECIMAL 후보로 검사한다.

- 모든 유효 샘플이 숫자로 변환 가능해야 한다.
- 정수와 소수 표현이 함께 존재하면 DECIMAL.
- 부동소수점(Double/Float)이 아닌 Decimal 기반 파싱을 사용한다.
- 초기 최대 precision은 38로 한다. 실제 Spark Decimal 지원 범위를 넘거나 precision/scale을 보존할 수 없으면 DECIMAL로 판정하지 않는다.
- 지수 표기, 천 단위 구분자, 통화 기호는 초기 허용 문법에서 제외한다.
- 선행 0 보존 대상은 DECIMAL로 판정하지 않는다.

### 7.6 선행 0 보존

숫자처럼 보이더라도 식별자일 가능성이 있는 표현은 원문 보존을 위해 STRING으로 판정한다.

| 값 | 결과 |
|---|---|
| `00123` | STRING |
| `00001` | STRING |
| `000` | STRING |
| `100` | INTEGER |
| `-100` | INTEGER |
| `0` | INTEGER |

초기 정책은 부호를 제외한 정수부가 0으로 시작하고 길이가 2자리 이상인 숫자 표현을 선행 0 보존 대상으로 본다. 이 정책은 DECIMAL 판정보다 먼저 적용한다. 즉 `001.20`도 STRING이다.

### 7.7 STRING 및 혼합 데이터

다음과 같은 경우 STRING으로 판정한다.

- 후보 타입으로 전체 유효 샘플을 일관되게 파싱할 수 없음
- 숫자와 일반 문자열 혼합
- 날짜 형식 또는 Timestamp 형식이 샘플 내에서 일관되지 않음
- 선행 0 보존 정책 적용
- 지원하지 않는 숫자 표현 또는 범위/정밀도 초과

| 샘플 | 결과 | 이유 |
|---|---|---|
| `A001, A002` | STRING | 문자열 |
| `100, ABC` | STRING | 숫자와 문자 혼합 |
| `00123, 00124` | STRING | 선행 0 |
| `100, 100.5` | DECIMAL | 정수·소수 공통 숫자형 |
| `2026-11-17, 2026-11-17 10:00:00` | STRING | DATE/TIMESTAMP 혼합 |
| `2026-11-17, UNKNOWN` | STRING | 날짜와 일반 문자열 혼합 |

STRING은 추론 오류가 아니라 원본 문자열 표현을 유지하는 정상 판정 결과다.

### 7.8 UNKNOWN

NULL 및 빈 문자열을 제외한 유효 샘플이 없으면 `inferred_data_type=UNKNOWN`, `inference_status=NO_DATA`, `inference_reason=NO_VALID_SAMPLE`로 저장한다.

## 8. 추론 근거 코드

| 코드 | 설명 |
|---|---|
| ALL_BOOLEAN | 모든 유효 샘플이 BOOLEAN 조건 충족 |
| ALL_TIMESTAMP | 모든 유효 샘플이 TIMESTAMP 조건 충족 |
| ALL_DATE | 모든 유효 샘플이 DATE 조건 충족 |
| ALL_INTEGER | 모든 유효 샘플이 INTEGER 조건 충족 |
| ALL_DECIMAL | 모든 유효 샘플이 DECIMAL 조건 충족 |
| LEADING_ZERO | 선행 0 보존 정책 적용 |
| MIXED_TYPE | 서로 다른 표현의 혼합 |
| INVALID_FORMAT | 지정 형식으로 전체 샘플 파싱 불가 |
| OUT_OF_RANGE | 숫자 범위 또는 정밀도 초과 |
| NO_VALID_SAMPLE | 유효 샘플 없음 |
| INFERENCE_ERROR | 추론 실행 오류 |

대표 근거 코드 하나를 `inference_reason`에 저장한다. 판정에 사용된 원본 샘플 값은 메타데이터 테이블에 저장하지 않는다.

## 8-1. 의미 타입 판정

물리 타입 추론과 별개로 `semantic/semantic_detection.py`의 `detect_semantic_type`이 `EMAIL`, `PHONE`, `DATE_OF_BIRTH`를 판정한다. 물리 타입 결과는 바뀌지 않는다.

| 필드 (nullable) | 의미 |
|---|---|
| `semantic_type` | `EMAIL`, `PHONE`, `DATE_OF_BIRTH`, NULL |
| `semantic_status` | `CONFIRMED`, `CANDIDATE`, `AMBIGUOUS`, `NOT_DETECTED`, `NO_DATA` |
| `semantic_reason` | `NAME_AND_VALUE`, `SOURCE_METADATA`, `VALUE_ONLY`, `NAME_VALUE_CONFLICT` 등 |
| `semantic_valid_count`, `semantic_match_count`, `semantic_match_ratio` | NULL·공백을 뺀 판정 표본과 일치 수 |
| `semantic_evidence` | 이름 힌트·타입별 비율 JSON. 원본 값은 넣지 않는다 |
| `semantic_ruleset_version` | 판정 규칙 버전 |

판정 기준

- `CONFIRMED`: 원천 메타데이터 선언 + 일치율 0.5 이상, 또는 컬럼명 근거 + 일치율 0.8 이상.
- `CANDIDATE`: 이름 근거 없이 값만 일치(EMAIL·PHONE, 유효 20건 이상, 0.9 이상). DQ 룰을 적용하지 않는다.
- `DATE_OF_BIRTH`는 컬럼명 또는 원천 메타데이터 근거가 있어야 한다. 날짜 값만으로는 판정하지 않는다.
- 부정 힌트(`_yn`, `_id`, `코드`, `동의` 등)가 있으면 이름 근거로 쓰지 않는다.
- 공유 표본의 유효 값이 20건 미만이고 이름·메타 근거가 있으면, 같은 파일의 해당 컬럼에서 공백 아닌 값을 최대 500건 읽어 판정한다.
- 원천 메타데이터는 `infer_file_types(source_semantic_types={column_position: type})` 인터페이스만 있고, 현재 파이프라인 입력은 없다.

기존 테이블에는 저장 전에 `ALTER TABLE ... ADD COLUMNS`로 필드를 추가한다. 기존 행은 NULL이며 소비자는 의미 검사를 하지 않는다. 값을 채우려면 해당 파일의 Type Inference를 다시 실행한다.

## 8-2. 표시용 유형 판정

`type_inference/display_type_rules.py`가 `URL`, `URI`, `IDENTIFIER_CANDIDATE`를 판정해 nullable 필드 `display_type`, `display_type_reason`, `display_type_valid_count`, `display_type_match_count`, `display_type_rule_version`에 저장한다. 추론 타입과 의미 타입은 바뀌지 않으며 파일 스키마 JSON과 `type_profile_sha256`에는 포함하지 않는다. 기준은 [표시용 유형과 값 분포](profiling-display-types.md)를 본다.

## 9. 저장 및 재실행 정책

### 9.1 누적 기준

동일 Schema ID를 공유하는 파일이라도 실제 값의 표현은 다를 수 있다. 따라서 파일별 결과를 배치 단위로 누적한다.

| batch_id | file_id | column_name | inferred_data_type |
|---|---|---|---|
| B001 | F001 | customer_id | INTEGER |
| B001 | F001 | join_date | DATE |
| B002 | F002 | customer_id | STRING |
| B002 | F002 | join_date | DATE |

### 9.2 Upsert

- 신규 `batch_id + file_id + column_position`: INSERT
- 동일 키 재실행: MERGE UPDATE
- 다른 배치의 결과: 신규 행 INSERT
- 과거 배치 결과: 보존

동일 배치 재실행은 최신 결과로 갱신한다. 별도 실행 이력 보존 요구가 생기면 `run_id` 또는 `inference_version`을 추가 검토한다.

## 10. 공통 조회 인터페이스

Profiling, DQ, AI Mapping이 중복 조회 로직을 만들지 않도록 공통 조회 함수를 제공한다.

```python
get_file_type_inference(
    batch_id=batch_id,
    file_id=file_id,
)
```

반환 필드:
- column_position
- column_name
- source_data_type
- inferred_data_type
- inference_status
- inference_reason

조회 결과는 DataFrame 또는 Dictionary 등 후속 모듈이 공통으로 사용할 형태로 반환한다. 실제 구현 시 기존 프로젝트의 모듈 및 Notebook 리소스 규칙에 맞춰 위치를 확정한다.

| 소비 모듈 | 활용 |
|---|---|
| Profiling | 추론 타입별 통계·분포 분석 기준 |
| DQ | 전체 데이터에 대한 타입 적합성 및 품질 규칙 검증 기준 |
| AI Mapping | Target Model 타입 적합성 판단 및 매핑 추천 |

SUCCESS가 아닌 결과는 소비 모듈이 상태를 확인하도록 한다. UNKNOWN/NO_DATA를 임의로 STRING으로 바꾸지 않는다. DQ는 추론 샘플과 무관하게 전체 대상 데이터의 실제 유효성을 검증해야 한다.

## 11. 파일별 통합 JSON

Type Inference 완료 후 `LH_MAPS_META/Files/schemas/{batch_id}/{file_id}.json`에 파일별 문서를 생성한다. 동일 `schema_id`를 공유해도 배치와 파일 경로가 달라 문서가 분리된다. 동일 `batch_id + file_id` 재실행은 해당 문서만 원자적으로 교체한다.

최상위 필드는 `batch_id`, `file_id`, `schema_id`, `schema_hash`, `metadata_version`, `column_count`, `columns`다. `columns`는 `column_position` 오름차순이며, 기존 Schema Definition 필드(`column_position`, `column_name`, `source_data_type`, `nullable`)와 Type Inference 필드(`inferred_data_type`, `inference_status`, `inference_reason`, `sample_count`, `inference_method`)를 포함한다. 의미 타입 판정이 있는 행은 `semantic_*` 8개 필드를 함께 포함한다(`metadata_version` `1.1`). 표본 원본 값은 저장하지 않는다.

Schema Definition과 추론 결과는 `column_position`으로 조인한다. 추론 결과 조회는 `batch_id`와 `file_id` 모두로 제한하고, JSON 식별자가 저장된 Delta 행과 일치하는지 검증한다. 조인 키 누락·중복, 컬럼 수 또는 위치 불일치는 JSON을 쓰기 전에 오류로 처리한다.

AI 소비 규칙:

- `inference_status == "SUCCESS"`일 때만 `inferred_data_type`을 타입 힌트로 사용한다.
- `UNKNOWN` 및 `ERROR` 상태의 `inferred_data_type`은 확정 타입으로 취급하지 않는다. 기존 `NO_DATA`도 유효 표본이 없는 상태다.
- `sample_count`는 표본 규모이며, 보정되지 않은 신뢰도 점수가 아니다.

기존 `{schema_id}.json` 소비자는 신규 경로로 전환해야 한다. JSON 최상위 `batch_id`와 `file_id`로 데이터 파일을 식별하고, `schema_id`와 `schema_hash`로 공통 구조 참조를 유지한다. Schema Definition, Hash, ID 정책은 변경하지 않는다.

## 12. 테스트 및 검증 기준

| 영역 | 입력/상황 | 기대 결과 |
|---|---|---|
| BOOLEAN | true/false, yes/no | BOOLEAN |
| TIMESTAMP | 지원 ISO/시간 형식 | TIMESTAMP |
| DATE | 지원 날짜 형식 | DATE |
| DATE 유효성 | 2026-02-30 | DATE 판정 실패 |
| INTEGER | 100, -100, 0 | INTEGER |
| DECIMAL | 10.5, 20.5 | DECIMAL |
| 숫자 혼합 | 100, 100.5 | DECIMAL |
| 선행 0 | 00123, 00456 | STRING |
| 혼합 데이터 | 100, 200, ABC | STRING |
| 날짜 혼합 | DATE와 TIMESTAMP 혼합 | STRING |
| 유효 샘플 없음 | NULL 및 빈 문자열만 존재 | UNKNOWN / NO_DATA |
| 샘플 0행, 컬럼에 값 있음 | 소량 데이터에서 랜덤 샘플이 비었으나 전체 컬럼에 값 존재 | 전체 컬럼 보완 1건으로 추론 (SUCCESS, FALLBACK_SAMPLE) |
| 샘플 0행, 컬럼 전체가 비어 있음 | 전체 컬럼이 NULL/공백 | UNKNOWN / NO_DATA |
| 시스템 컬럼 | `__maps_meta_*` | 추론 제외 |
| 파일별 차이 | 같은 Schema ID, 다른 값 표현 | 파일별 서로 다른 결과 |
| 배치 누적 | 다른 batch_id | 각각 별도 행 |
| 재실행 | 동일 논리 키 재처리 | 중복 없이 MERGE UPDATE |
| 원본 보존 | 추론 실행 전후 | Bronze 및 Schema Definition 변경 없음 |

추가 검증:
- 동일 샘플 DataFrame을 모든 컬럼 판정에 재사용하는지 확인
- 전체 행 수 사전 `count()`를 호출하지 않는지 확인
- Bronze 전체 데이터를 Driver로 `collect()`하지 않는지 확인
- Schema Definition, Hash, Schema ID 정책이 유지되는지 확인
- 파일별 JSON 격리, 재실행 원자 교체, 조인 및 상태 검증 통과
- Python 소스와 Fabric Built-in Resources 동기화 테스트 통과

## 13. 구현 파일 계획

기존 저장소의 실제 패키지 구조와 Notebook 리소스 배치를 확인한 뒤 최종 경로를 확정한다. 초기 후보:

| 파일 | 역할 |
|---|---|
| `src/data_pipeline/type_inference/inference_config.py` | 샘플링 및 타입 판정 설정 |
| `src/data_pipeline/type_inference/inference_rules.py` | 타입별 파싱·판정 규칙 |
| `src/data_pipeline/type_inference/inference_runner.py` | 샘플 추출 및 컬럼별 추론 orchestration |
| `src/data_pipeline/type_inference/inference_repository.py` | Delta 테이블 생성·MERGE 저장 |
| `src/data_pipeline/type_inference/inference_reader.py` | 공통 조회 함수 |
| `src/data_pipeline/type_inference/inference_json_writer.py` | 검증된 파일별 통합 JSON 원자 저장 |
| `tests/` | 타입 판정, Repository, Reader 단위 테스트 |
| Fabric Notebook Built-in Resources | 실행 Notebook 및 동기화 대상 모듈 |

## 14. 구현 시 유의사항

1. 기존 Schema Definition, Hash, Schema ID 정책은 변경하지 않는다. 공통 `{schema_id}.json` 산출은 파일별 JSON으로 대체한다.
2. 신규 테이블의 MERGE는 논리 키 기준 중복을 방지하도록 구현한다.
3. Spark DataFrame 전체를 Driver로 가져오지 않는다.
4. 샘플링 및 판정 설정을 코드와 분리해 관리한다.
5. 날짜·Timestamp 파싱은 명시적 포맷을 사용하고 Spark의 암묵적 형식 추론에 의존하지 않는다.
6. DECIMAL은 Decimal 기반으로 정밀도를 보존한다.
7. 샘플 기반 추론 결과를 전체 데이터의 품질 보증으로 간주하지 않는다.
8. 기존 Profiling/DQ 구현 변경은 별도 작업으로 분리하고, 이번 기능에서는 공통 조회 인터페이스까지만 제공한다.

---

## 최종 설계 결론

Schema Definition은 공통 컬럼 구조를 관리하고, 파일별 JSON은 AI가 배치·파일별 스키마와 추론 결과를 함께 참조하는 산출물이다.

파일별 데이터 타입 특성은 `LH_MAPS_META__schema_registry.file_type_inference` Delta 테이블에 `batch_id + file_id + column_position` 기준으로 누적 관리한다.

Type Inference는 Bronze 이후 Profiling 및 DQ보다 먼저 실행하며, Profiling·DQ·AI Mapping은 공통 조회 함수를 통해 동일한 파일별 추론 결과를 사용한다.
