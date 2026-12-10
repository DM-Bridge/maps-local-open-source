# 의미 타입(EMAIL·PHONE·DATE_OF_BIRTH) 감지 및 Profiling·DQ 연계 설계

- **갱신일:** 2026-11-26 (구현 반영판)
- **기준:** `origin/develop` `669a77f`에서 분기한 `feat/dq-semantic-types`
- 모듈별 상세 계약: [type-inference.md](type-inference.md) 8-1, [profiling.md](profiling.md), [technical-dq.md](technical-dq.md)

## 1. 실행 흐름

```text
001 Bronze → (파일별) 002 Schema → 003 Type Inference ─┬→ 004 Profiling   (원본 값 집계)
                                    물리 타입 + 의미 타입 └→ technical_dq     (검사 → 클렌징 → 재검사)
```

- 파이프라인 JSON은 바꾸지 않았다. DQ는 Profiling에 의존하지 않고 같은 `file_type_inference` 행을 읽는다.
- 조인 키는 `(batch_id, file_id, column_position)`이며 컬럼명(DQ는 `schema_id`까지)을 대조한다. Canonical `C{n}`은 `n = column_position`이다.

| 단계 | 입력 | 처리 | 출력 |
| --- | --- | --- | --- |
| Type Inference | 공유 표본, 컬럼명, 원천 메타(선택) | `infer_data_type`(변경 없음) + `detect_semantic_type` | `file_type_inference`의 `semantic_*` 8개 필드, 파일 JSON 1.1 |
| Profiling | 판정 + Bronze 원본 전체 행 | 타입 변환 실패 집계, 형식 분류 | `profiling.column_profile`의 적합성 컬럼 |
| DQ | `CONFIRMED` 판정 + Bronze | 원본 검사 → 실패 행 클렌징 → 같은 룰로 재검사 | candidate, `dbo.dq_semantic_result`, `dbo.dq_semantic_detail` (신규) |

## 2. 책임을 나눈 공통 모듈 `semantic/`

| 파일 | 내용 | 사용 |
| --- | --- | --- |
| `semantic_config.py` | 타입·상태·표준 패턴·임계치·버전·이름 힌트 | 003, 004, DQ |
| `semantic_detection.py` | 순수 Python 판정·값 검사 | 003 |
| `semantic_expressions.py` | 같은 규칙의 Spark 내장 함수식(UDF 없음) | 004, DQ |

Python과 Spark 구현의 일치는 같은 사례표를 양쪽에 적용하는 테스트로 고정한다(`tests/test_semantic_types.py`).

## 3. 판정 기준

| 조건 | 상태 |
| --- | --- |
| 유효 값 0 | `NO_DATA` |
| 원천 메타 선언, 일치율 ≥ 0.5 / 미만 | `CONFIRMED` / `AMBIGUOUS` |
| 이름 근거 1개, 일치율 ≥ 0.8 / 미만 | `CONFIRMED` / `AMBIGUOUS` |
| 이름 근거가 두 타입 | `AMBIGUOUS` |
| 이름 근거 없음, EMAIL·PHONE 값 일치율 ≥ 0.9, 유효 ≥ 20 | `CANDIDATE` (부정 힌트가 있으면 `AMBIGUOUS`) |
| 그 외, 날짜만 일치하는 컬럼 포함 | `NOT_DETECTED` |

- 일치율의 분모는 NULL·공백을 뺀 값이다.
- 판정용 일치는 검증 룰보다 넓다. 전화는 유선번호·국가번호도 "전화번호처럼 보임"으로 센다. 그래야 컬럼이 확정되고 DQ가 해당 값을 FAIL로 보고한다.
- 값만으로의 전화 후보는 선행 0을 요구해 숫자 ID를 제외한다.
- `DATE_OF_BIRTH`는 이름 또는 원천 메타 근거가 필수다.
- 표본의 유효 값이 20건 미만이고 근거가 있으면 해당 컬럼 값을 최대 500건 보충한다. 파일의 유효 값이 20건 미만이어도 이름과 값이 맞으면 `CONFIRMED`다.

## 4. 표준 형식과 클렌징

| 타입 | 표준(PASS) | 실패 행 클렌징 | 재검사 후에도 FAIL |
| --- | --- | --- | --- |
| DOB | `YYYY-MM-DD` + 실제 날짜(연도 0000 제외) | 앞뒤 공백 제거, `yyyy-M-d`·`yyyy/M/d`·`yyyy.M.d`(구분자 동일)·`yyyyMMdd` 변환 | `1999-99-99`, 평년 `02-29`, `01/02/1999`, 시각 포함 |
| PHONE | `[0-9]{3}-[0-9]{4}-[0-9]{4}` | 앞뒤 공백 제거, ASCII 숫자 11자리(숫자 사이 공백·탭·점·하이픈 허용) 변환 | 자릿수 불일치(10자리 유선·구 휴대전화 포함), 문자, `+82`, 괄호, 전각 숫자 |
| EMAIL | 계정 `[A-Za-z0-9_+-]`와 내부 단일 점, `@` 1개, 라벨 2개 이상, 마지막 라벨 영문 2자 이상 | 앞뒤 공백 제거 | `@@`, 빈 라벨, 내부 공백, 양끝·연속 점, `%` 등 |

- 전화 앞자리는 문자열 그대로 보존하며 접두 번호는 제한하지 않는다(11자리면 변환).
- 도메인 라벨의 양끝 하이픈 금지와 마지막 라벨 영문 2자 이상은 요청 조건에 더한 제한이다. 한글 도메인과 `xn--` 최상위 도메인은 통과하지 않는다.
- 값은 **재검사를 통과한 경우에만** 바꾼다. 실패 행은 기존 기술 클렌징(개행·앞뒤 공백)만 적용된 값이다.
- NULL·빈 값(공백만 포함)은 형식 실패가 아니다. 배포 기술 DQ에는 필수값 룰이 없다. 필수값 판정은 `Baseline/02_dq_run`의 `NULL_CHECK`에만 있고 이 파이프라인에 연결돼 있지 않다.

### Baseline DQ에서 가져온 것

`Baseline/02_dq_run`의 순서(검사 → 정제 → 같은 조건으로 재검사 → 통과 값만 반영, `dq_engine.py:136-239`)와 전화 구분자·날짜 변환 개념을 가져왔다. 코드는 옮기지 않았다. `CleansingEngine`은 원천별 `bronze_{source}` 룰 dict와 업무키에 결합돼 있고, 전화 표준(숫자만)과 형태 정규식 재검사(`1999-99-99` 통과)가 이번 표준과 다르다.

## 5. 실행 식별과 추적

- `RULE_SET_VERSION = technical-1.1.0`, `CLEANSING_SET_VERSION = cleansing-1.1.0`, `SEMANTIC_RULE_VERSION = semantic-format-1.0.0`.
- `dq_run_id`는 위 버전과 적용 대상 `(position, name, type, rule)` 해시를 포함한다.
- candidate는 파일당 하나이므로 "마지막 게시가 같은 `dq_run_id`이고 테이블에 다른 run의 행이 없음"일 때만 재사용한다.
- 최초 결과·적용 룰·재검사 결과는 `dq_semantic_detail`, 컬럼 합계는 개발 노트북에서 `dq_check_result`의 `COLUMN` 행([dq-check-result.md](dq-check-result.md)), 배포 노트북에서 `dq_semantic_result`. 원문은 복제하지 않는다.

## 6. 격리·Silver 제외 (이번 범위 밖)

**현재 동작:** 재검사 FAIL 행도 candidate에 남고 `silver_load`가 그대로 Silver에 적재한다. 경고 코드와 상세 테이블에 FAIL이 남을 뿐이다.

정책이 정해지면 바꿀 지점

| 위치 | 변경 |
| --- | --- |
| `dq/dq_config.py` `load_technical_rules` | `WARN`+`FLAG` 제한 해제, `QUARANTINE` 허용 |
| `dq/dq_runner.py` `prepare_candidate_rows` | FAIL 행 분리, 행 보존식 `input = candidate + quarantine + blank` |
| `dq/dq_orchestrator.py` | 격리 테이블 쓰기·건수 검증·게시 순서 |
| `dq/dq_identity.py` `can_reuse_candidate` | 격리 결과까지 재사용 조건에 포함 |
| `silver_load`, `mapping_run` 게이트 | 줄어든 행 수와 제외 정책 확인 |

## 7. 알려진 한계

- Profiling 결과는 `column_profile` 한 테이블에 Delta 커밋 1회로 저장한다([Profiling v2](profiling.md)). 기존 환경은 [전환 절차](profiling-unified-table-migration.md)를 먼저 적용한다.
- Profiling과 DQ가 병렬이므로 판정은 003 완료 시점의 값을 읽는다. 실행 중 003을 다시 돌리면 두 결과가 다른 판정을 볼 수 있다.
- `column_profile`의 `min_value`/`max_value`는 DATE·INTEGER 컬럼에서 원본 값(생년월일 포함)을 저장한다. 노트북 화면에서는 감췄지만 테이블 저장은 바꾸지 않았다.
- Bronze 적재의 파싱 실패 예외와 `silver_load`의 오류 출력은 이번에 바꾸지 않았다. Spark 예외에 행 값이 포함될 수 있다.
- 원천 업무 메타데이터 입력 경로는 없다(함수 인자만 있음).
- 10자리 전화번호는 전화번호로 확정된 컬럼에서 FAIL이 된다. `Baseline`의 숫자만 표준(`01045683510`)과 형식이 달라 Mapping 전화 변환과 함께 확인이 필요하다.
