# 의미 타입 Quarantine 분리와 표본·검사 비용 영향 분석

- **작성일:** 2026-11-27. 코드는 수정하지 않았다.
- **기준:** `origin/develop` `de5137d`의 `fabric/Development_bolyun`, 그리고 미커밋 구현이 있는 `.worktrees/semantic-types` (`feat/dq-semantic-types`, 기준 `669a77f`). `669a77f → de5137d`의 변경은 mapping 쪽이며 구현 파일과 겹치지 않는다.
- **줄 번호:** 별도 표기가 없으면 `.worktrees/semantic-types/fabric/Development_bolyun/` 기준. `DQ/`=`005_dq_run_blk…/builtin/dq/`, `TI/`=`003_type_inference_blk…/builtin/type_inference/`, `PR/`=`004_profiling_blk…/builtin/profiling/`, `SL/`=`006_silver_load_blk…/builtin/silver_load/`, `MR/`=`src/data_pipeline/mapping_run/`.

## 0. Development_bolyun 연결 상태

| 파이프라인 | 호출 | 의미 타입 관점의 문제 |
| --- | --- | --- |
| `PL_BRONZE_LOAD Test` | `00_bronze_load Copy_blk` → 파일별 `001_schema_blk` → `003_ti_blk` → `005_dq_blk` | **Profiling 활동 없음.** `files`를 넘기지 않음(전달 가정 필요) |
| `PL_Profiling_Test_min_원본_수정중` | **배포 폴더** 002·003·004 + 개발 005 DQ | 003·004가 배포본이라 개발 폴더만 반영하면 판정·집계가 생기지 않음 |
| `PL_SILVER Test1.0` | `004_profiling_blk`에 `file_ids` 전달 | 노트북 매개변수는 `batch_id, file_id`. `file_id`가 비어 실패 |
| `PL_BRONZE_Test_Min_원본_수정중` | 배포 001만 | 해당 없음 |
| (없음) | `006_silver_load_blk` | 어느 파이프라인도 호출하지 않음. 수동 |
| `PL_MAPPING`, `PL_GOLD_LOAD` 등 | 007, 008 | DQ·Silver 이력의 소비자 |

**반영 상태:** 구현은 개발 003·004·005에도 들어 있지만 **미커밋**이다. `develop`과 Fabric의 `Development_bolyun`에는 의미 타입 코드가 없다.

반영해야 할 파일

| 대상 | 파일 |
| --- | --- |
| 개발 003 | `notebook-content.py`, `builtin/semantic/*`, `type_inference/inference_{runner,repository,json_writer}.py` |
| 개발 004 | `notebook-content.py`, `builtin/semantic/*`, `profiling/profiling_{functions,runner,conformance}.py` |
| 개발 005 | `notebook-content.py`, `builtin/semantic/*`, `dq/{dq_config,dq_runner,dq_orchestrator,dq_repository,dq_identity,semantic_dq}.py`, `dq/rules/*.csv` |
| 원본 | `src/data_pipeline/{semantic,dq,type_inference}/` |
| 파이프라인 (**미반영**) | `PL_BRONZE_LOAD Test`에 Profiling 활동(003 성공 후, DQ와 병렬)과 `files`, `PL_SILVER Test1.0`의 매개변수 정리 |

---

## 1. 최종 FAIL의 Quarantine 분리

### 1-1. 현재 동작과 코드 근거

`develop`에는 의미 검사가 없어 전 공백 행만 빠진다. 워크트리 구현도 FAIL 행을 그대로 게시한다.

| 지점 | 근거 | 동작 |
| --- | --- | --- |
| 행 선택 | `DQ/dq_runner.py:174-181` | 비공백 행 전부가 `candidate_df` |
| 최종 FAIL 판정 | `DQ/semantic_dq.py:39-84` | 임시 컬럼 `__dq_sem_{i}_failed`, `_recheck` |
| 임시 컬럼 제거 | `DQ/dq_runner.py:203-207` | 이 지점 이후에는 행 플래그가 없음 |
| Staging·게시 | `DQ/dq_orchestrator.py:115-165` | FAIL 포함 전체를 candidate에 overwrite |
| Silver | `SL/silver_loader.py:107-123, 178-198` | candidate 전체 복사 |
| FAIL 기록 | `DQ/semantic_dq.py:127-142` | `dq_semantic_detail.final_result = 'FAIL'` |

**최종 FAIL `record_id` 확보**

| 방법 | 평가 |
| --- | --- |
| `prepare_candidate_rows` 안에서 `OR(failed AND NOT recheck)` 행 플래그 생성 (`dq_runner.py:203` 직전) | **권장.** 조인 없이 같은 행에서 분기 |
| `dq_semantic_detail`을 `dq_run_id, attempt_no`로 읽어 anti join | 검증용으로만. 저장 후 읽기와 조인이 추가되고 `record_id`가 NULL이면 연결 불가 |

의미 대상이 있는데 `record_id`가 NULL이거나 중복이면 DQ를 실패시키는 것을 권한다. 현재는 NULL을 허용한다.

### 1-2. 저장소 제안

| 항목 | 내용 |
| --- | --- |
| 위치 | `LH_MAPS_SILVER__quarantine.quarantine_file_<hex>` |
| 가능 여부 | Lakehouse 정의에 `defaultSchema: dbo`가 있고 DQ가 같은 Lakehouse에 `CREATE SCHEMA IF NOT EXISTS candidate`를 실행한다(`dq_orchestrator.py:30-33`). 같은 방식이 가능할 것으로 보이며 **Fabric 미확인** |
| Baseline 충돌 | Baseline은 `quarantine.{source}`를 쓴다. 테이블 이름이 달라 충돌 없음. Gold의 `quarantine.mapping_quarantine`은 다른 Lakehouse |
| 초기화 | `ensure_candidate_schema`와 같은 위치에서 스키마 생성 |
| 권한 | 실행 ID에 `LH_MAPS_SILVER` 스키마·테이블 쓰기. 005 노트북에는 SILVER Lakehouse가 이미 연결돼 있음. 원본 개인정보가 들어가므로 조회 권한 제한(OneLake 보안 설정 방식은 미확인) |
| 단위 | 파일당 1테이블, 매 실행 overwrite (candidate와 대칭). 격리 0건이어도 빈 테이블로 덮어써 이전 행 제거 |
| 컬럼 | candidate의 전 컬럼(업무 + `__maps_meta_*` + `__maps_dq_run_id` + `__maps_dq_warning_codes`) + `__maps_dq_attempt_no`, `__maps_dq_quarantined_at` |
| 행 | 격리 대상 1행 = 1건. 실패 컬럼 수와 무관 |
| 값 | candidate에 게시됐을 값(재검사 통과 컬럼은 정제됨, 실패 컬럼은 기술 trim만). 원본은 Bronze |

**실패 사유:** `dq_semantic_detail`에 이미 (record × 컬럼) 단위로 있으므로 **중복 저장하지 않는다.** 두 키(`dq_run_id, attempt_no`)로 조인한다. 웹이 한 테이블만 읽어야 한다면 그때 `__maps_dq_failed_rules`(JSON 문자열) 한 컬럼을 추가한다.

```sql
SELECT q.__maps_meta_record_id,
       concat_ws(', ', collect_list(concat(d.column_position, ':', d.rule_id))) AS failures
FROM LH_MAPS_SILVER__quarantine.quarantine_file_<hex> q
JOIN LH_MAPS_META__dbo.dq_semantic_detail d
  ON  d.record_id = q.__maps_meta_record_id
  AND d.dq_run_id = q.__maps_dq_run_id
  AND d.attempt_no = q.__maps_dq_attempt_no
  AND d.final_result = 'FAIL'
GROUP BY q.__maps_meta_record_id
```

### 1-3. 분기 시점, 부분 실패, 재시도

두 Delta 테이블을 한 트랜잭션으로 쓸 수 없다. 상태를 먼저 바꾸고 하위 게이트가 상태를 보게 한다.

| 순서 | 작업 | `publish_status` |
| --- | --- | --- |
| 1 | 이력 `RUNNING` | `NOT_PUBLISHED` |
| 2 | 비공백 전 행을 플래그와 함께 staging에 **한 번** 기록 | 〃 |
| 3 | `input = pass + fail + blank` 확인, `record_id` 중복 확인 | 〃 |
| 4 | 룰 결과·의미 결과·상세 저장 | 〃 |
| 5 | 이력 갱신 | **`PUBLISHING`** |
| 6 | staging에서 quarantine overwrite | 〃 |
| 7 | staging에서 candidate overwrite | 〃 |
| 8 | 두 테이블의 건수·`dq_run_id`·교집합 0 검증 | 〃 |
| 9 | 이력 `SUCCEEDED` | `CANDIDATE_PUBLISHED` (값 유지: Mapping 게이트 호환) |
| 실패(5 이후) | `FAILED`, `failed_stage` | **`PUBLISH_INCOMPLETE`** |

분기를 staging에서 하는 이유: 현재 `candidate_df`는 지연 평가라 쓰기마다 Bronze에서 다시 계산한다. 두 번 따로 계산하면 그 사이 Bronze가 바뀔 때 두 결과가 어긋난다.

재시도는 `attempt_no`를 올리고 두 테이블을 모두 다시 overwrite하므로 중복이나 이전 격리 행이 남지 않는다.

**함께 막아야 하는 기존 틈**

| 틈 | 근거 | 결과 | 수정 |
| --- | --- | --- | --- |
| Silver가 **과거 성공 이력**만 본다 | `SL/silver_repository.py:126-142` | 새 실행이 게시 중 실패해도 이전 성공이 선택됨 | 파일의 **가장 최근 시도**가 성공이어야 적재 |
| 빈 candidate는 run ID 검사를 통과 | `SL/silver_loader.py:117-123` (`set() - {id}` = 공집합) | 전건 FAIL 후 실패한 실행의 빈 candidate를 이전 실행 것으로 적재할 수 있음 | 게시 건수를 이력과 대조 |
| 재사용 판정이 candidate만 본다 | `DQ/dq_identity.py` `can_reuse_candidate` | quarantine만 새 실행 결과인 상태를 재사용 | 최근 시도 성공 + quarantine run ID + 두 건수까지 확인 |
| 동시 실행 잠금 없음 | notebook attempt 계산 | 같은 파일 병행 실행이 섞일 수 있음 | 8단계 검증으로 탐지. 파일 단위 직렬 실행 유지 |

**건수 저장:** 현재 `dq_run_history`에는 건수가 없다. nullable 컬럼 `input_row_count, candidate_row_count, quarantine_row_count, excluded_blank_row_count`를 `SL/silver_repository.py`의 `_ensure_history_columns` 방식으로 추가하기를 권한다. 기존 문서는 "건수는 이력에 두지 않는다"고 정했으므로 합의가 필요하다.

**전체 PASS:** quarantine 빈 테이블. **전체 FAIL:** candidate 빈 테이블, `SUCCEEDED`. Silver를 적재하면 0행으로 교체된다. 0행 Silver를 허용할지, Mapping이 0행에서 정상 동작하는지는 확인이 필요하다(게이트는 `row_count >= 0` 허용, 엔진 동작은 미확인).

### 1-4. 변경 지점

| 파일 | 변경 |
| --- | --- |
| `DQ/rules/technical_dq_rule_def.csv` | 의미 룰 3개를 `ERROR` + `QUARANTINE`. 버전 상향 |
| `DQ/dq_config.py:44-49` | 의미 selector에만 `QUARANTINE` 허용. 기술 룰은 `WARN`+`FLAG` 유지. quarantine 상수 |
| `DQ/dq_runner.py` | 행 플래그, `record_id` 검증, 보존식 `candidate + quarantine + blank`(`:214`). 룰 요약·컬럼 집계·상세는 **분기 전 전 행** 기준 유지(`:183-202`) |
| `DQ/dq_orchestrator.py` | 1-3의 순서와 검증 |
| `DQ/dq_repository.py` | 이력 컬럼 추가, 새 상태 값 |
| `DQ/dq_identity.py`, 005 노트북 | 재사용 조건, 건수 출력 |
| `SL/silver_loader.py`, `silver_repository.py` | 최근 시도·건수 게이트 |
| `docs/technical-dq.md`, `mapping-run.md` | 계약 |

### 1-5. 하위 영향

| 소비자 | 영향 |
| --- | --- |
| Candidate 조회 | 행 수가 입력보다 적어짐. 의미 FAIL 경고 코드는 candidate에서 사라지고 기술 경고는 남음 |
| Silver 수동 적재 | 코드 변경 없이도 격리 행은 빠지지만 위 게이트 수정 필요. **기존 Silver의 FAIL 행은 `silver_load`를 다시 실행할 때까지 남음** |
| Delta 이력 | 이전 Silver 버전에는 FAIL 행이 남음 |
| Mapping | `PinnedSilverCatalog`는 DQ 최신 시도가 pin과 다르면 차단(`MR/silver_binding.py:46-53`). 기본 게이트는 `dq_run_id`로만 찾으므로(`MR/mapping_gates.py:133-140`) 옛 snapshot이 통과할 수 있음. 룰 버전이 바뀌면 `dqRuleRevision`을 고정한 승인은 다시 받아야 함 |
| 재처리 | 룰 버전 상향으로 모든 파일의 `dq_run_id` 변경 |
| 웹 건수·상태 | 저장소에서 웹의 조회 코드는 찾지 못함. `candidate_row_count`를 입력 건수로 쓰는 곳이 있으면 틀려짐. `PUBLISHING`, `PUBLISH_INCOMPLETE` 처리 필요 |
| 삭제 | `bronze_delete`는 candidate·Silver를 지우지 않음. quarantine의 개인정보 보존·삭제 정책 필요 |

### 1-6. 검증 케이스

```python
run = "<dq_run_id>"
q = f"LH_MAPS_SILVER__quarantine.quarantine_file_{hex_id}"
c = f"LH_MAPS_SILVER__candidate.candidate_file_{hex_id}"
h = spark.sql(f"""SELECT * FROM LH_MAPS_META__dbo.dq_run_history
    WHERE file_id = '{file_id}' ORDER BY started_at DESC, attempt_no DESC LIMIT 1""").first()
cn, qn = spark.table(c), spark.table(q)
assert h.run_status == "SUCCEEDED" and h.publish_status == "CANDIDATE_PUBLISHED"
assert h.input_row_count == cn.count() + qn.count() + h.excluded_blank_row_count   # 제안 컬럼
key = "__maps_meta_record_id"
assert cn.join(qn, key, "inner").count() == 0
for t in (cn, qn):
    assert t.count() == t.select(key).distinct().count()
    assert t.filter(f"__maps_dq_run_id <> '{run}'").count() == 0
failed = spark.sql(f"""SELECT DISTINCT record_id AS {key} FROM LH_MAPS_META__dbo.dq_semantic_detail
    WHERE dq_run_id = '{run}' AND attempt_no = {h.attempt_no} AND final_result = 'FAIL'""")
assert failed.exceptAll(qn.select(key)).count() == 0
assert qn.select(key).exceptAll(failed).count() == 0
```

| # | 케이스 | 기대 |
| --- | --- | --- |
| Q1 | `1999-99-99` 1행 | quarantine에만 1행. candidate·새 Silver에 없음. 상세 `final_result=FAIL` |
| Q2 | 클렌징 후 PASS | candidate에만, 정제 값 |
| Q3 | 한 행에서 이메일·생년월일 FAIL | quarantine 1행, 상세 2행 |
| Q4 | 기술 경고만 있는 행 | candidate |
| Q5 | 미확정 컬럼의 오류 | candidate (룰 미적용) |
| Q6 / Q7 | 전체 PASS / 전체 FAIL | 반대쪽 테이블 0행, 이전 행 없음, 보존식 일치 |
| Q8 | quarantine 쓰기 후 candidate 실패 | `PUBLISH_INCOMPLETE`, Silver 적재 거부 |
| Q9 | Q8 재시도 | 두 테이블 갱신, 중복 없음 |
| Q10 | A → B → A 판정 변경 | 재사용하지 않고 재실행 |
| Q11 | 전체 FAIL 중 candidate 쓰기 후 실패 | Silver가 이전 성공으로 적재하지 않음 |
| Q12 | `record_id` NULL·중복 | DQ 실패, 두 테이블 불변 |

---

## 2. 타입 추론 표본과 이메일 검사 비용

### 2-1. 물리 타입 추론의 현재 동작

| 항목 | 값 | 근거 |
| --- | --- | --- |
| 노트북 인자 | 표본 인자를 넘기지 않음(기본값 사용) | `003_type_inference_blk…/notebook-content.py` `infer_file_types(...)` |
| 기본값 | fraction 0.1, seed 42, 최대 10,000행 | `TI/inference_config.py:7-9` |
| 추출 | `sample(withReplacement=False, fraction, seed).limit(max).collect()` | `TI/inference_runner.py:138-148` |
| 표본 크기 | 계산식 없음. 행마다 확률 0.1의 Bernoulli. 기대값 `0.1N`, 상한 10,000. 행 수를 세지 않음 | 〃 |
| 스캔 | 표본이 작아도 원본 행을 읽으며 고른다. 정렬 없음. 큰 파일에서 상한을 채우면 `limit`이 뒤 파티션을 생략할 수 있고 앞 파티션에 치우침 | 〃 |
| 전수 확인 | 표본에 값이 없는 컬럼이 있을 때만, 전체를 한 번 집계해 컬럼당 값 1개 선택(`xxhash64` 최솟값, 정렬 없음) | `:24-47`, 호출부 |
| 그 밖의 action | 노트북 `limit(1).count()`, 저장 결과 재조회 | `notebook-content.py:206, 253`, `inference_reader.py:33` |

**10행 파일:** 원본 10행을 읽고, 이 CSV에서는 **1행**이 뽑혔다(로컬 Spark 4.3에서 확인). 값이 빈 4개 컬럼 때문에 10행을 한 번 더 읽는다. 앞선 보고서의 "컬럼당 1건"은 이 1행에서 나온 `sample_count`이며, 4개 컬럼의 1은 fallback 값이다. 설정값이 1인 것은 아니다. 10행에서 표본이 0행일 확률은 약 35%(0.9¹⁰)이고, seed가 같아 한 파일에서는 반복 결과가 같다.

### 2-2. 감지·집계·검사의 처리 범위 (현재 구현)

| 단계 | 행 범위 | 추가 action·스캔 |
| --- | --- | --- |
| 이메일 컬럼 감지 | 공유 표본 재사용. 유효 값 20 미만이고 이름·메타 근거가 있으면 **컬럼마다** 공백 아닌 값 앞에서 최대 500건 추가(무작위 아님) | 보충 컬럼 수만큼 action. 값이 500건 미만이면 파일 끝까지 읽음 (`TI/inference_runner.py:50-73`) |
| Profiling 원본 집계 | 전 행 | 컬럼당 `profile_column` 1회 + 의미 컬럼당 `semantic_counts` **1회 더** (`PR/profiling_functions.py:138`, `profiling_conformance.py:43`). 캐시 없음 |
| DQ 행 검사 | 비공백 전 행 | 판정식은 기존 행 변환에 포함. `column_results` 집계 1회, 상세는 대상 컬럼 수만큼 union, 이후 Staging·게시·건수 확인에서 반복 계산. 캐시 없음 |

### 2-3. 로컬 실측

조건: Windows, Spark 4.3.0 `local[1]`, CSV(multiLine), 합성 8컬럼(의미 대상 4), 3회 중앙값, 기술 클렌징 UDF는 JVM 대체, Delta 쓰기 제외. 변경안은 메모리에서만 바꾼 시제품이다. `읽은 레코드`는 Spark stage의 `inputRecords` 합이며, **CSV에서는 NULL 필터에 걸린 행이 빠져** 희소 컬럼 보충처럼 전체를 읽어도 적게 집계된다. 100,000행은 로컬 Spark가 3회 연속 실패해 **미실측**이다.

**Type Inference** (jobs / 읽은 레코드 / 초)

| 입력 | 의미 판정 없음 | 현재 | 표본 재사용만 | 부족 시 집계 1회 |
| --- | --- | --- | --- | --- |
| 제공 CSV 10행 | – | 5 / 40 / 0.79 | 3 / 20 / 0.40 | – |
| 합성 10행 | 3 / 20 / 0.25 | 7 / 51 / 0.49 | 3 / 20 / 0.18 | 5 / 30 / 0.58 |
| 합성 1,000행 | 1 / 1,000 / 0.16 | 2 / 1,005 / 0.24 | 1 / 1,000 / 0.13 | 3 / 2,000 / 0.84 |

**Profiling** (판정 건수는 두 방식이 동일)

| 입력 | 현재 | 의미 집계를 컬럼 프로파일에 병합 |
| --- | --- | --- |
| 10행 | 26 / 121 / 2.51 | 18 / 81 / 2.12 |
| 1,000행 | 26 / 12,001 / 3.80 | 18 / 8,001 / 3.47 |

**DQ** (staging 대신 noop 쓰기 + 상세 noop 쓰기)

| 입력 | 의미 대상 없음 | 현재 | 상세를 한 번에 생성 |
| --- | --- | --- | --- |
| 10행 | 13 / 40 / 1.21 | 22 / 150 / 3.59 | 22 / 120 / 2.67 |
| 1,000행 | 13 / 4,000 / 1.37 | 22 / 15,000 / 5.29 | 22 / 12,000 / 4.90 |

**판정 차이**

| 상황 | 현재 | 표본 재사용만 |
| --- | --- | --- |
| 제공 CSV의 `BRTH_YMD`, `HP_NO` | CONFIRMED (10건) | CONFIRMED (**1건**) |
| 10행 중 표본에 뽑힌 1행이 잘못된 이메일 | CONFIRMED (10건) | **AMBIGUOUS** → 컬럼 전체 DQ 미적용 |
| 희소 이메일 컬럼(10행 중 값 1개) | CONFIRMED (1건) | **NO_DATA** |
| 표본 밖 잘못된 이메일 (10행, 1,000행) | DQ 최종 FAIL 1건, Profiling `invalid` 1 | 컬럼이 확정되면 동일 |

### 2-4. 변경안 검토와 권고

| 대상 | 권고 | 이유 |
| --- | --- | --- |
| Profiling | **병합** | 의미 컬럼 4개에서 job 8개, 전체 스캔 4회 감소. 결과 동일 |
| DQ | `column_results`를 룰 건수 집계에 합치고, 상세를 한 번의 `explode`로 생성. Quarantine 작업의 단일 staging과 함께 | 상세 병합만으로 스캔 3회 감소. job 수는 같았음. 집계 합치기는 미측정 |
| 감지: 표본만 재사용 | **그대로는 권하지 않음** | 값 1개로 확정되거나, 1개의 오류가 컬럼 전체 DQ를 끔. 격리 정책에서는 오판 비용이 커짐 |

감지를 표본만으로 바꾸려면 최소 증거 정책을 함께 정해야 한다. 현재 판정 코드는 이름 근거가 있으면 건수와 무관하게 확정한다(`semantic/semantic_detection.py`).

| 선택지 | 비용 | 한계 |
| --- | --- | --- |
| A. 표본만 + 유효 20 미만이면 `CANDIDATE` | 추가 0 | 작은 파일은 DQ가 거의 적용되지 않음 |
| B. 부족한 컬럼들을 **한 번의** `select(대상).limit(500)`로 보충 (권장) | 컬럼 수와 무관하게 action 1, 최대 500행 | 500행 안에 값이 없는 희소 컬럼은 `NO_DATA`. **미측정** |
| C. 현재 방식 | 부족 컬럼당 action 1 | 희소 컬럼에서 파일 끝까지 읽음 |
| D. 전체 집계 1회 | 전체 스캔 1회 | 1,000행 측정에서는 현재보다 느림 |

DQ가 전 행을 검사하므로 표본 밖 오류는 **컬럼이 확정되기만 하면** 잡힌다.

### 2-5. Fabric에서 측정할 항목

- 파일 크기(10 / 1만 / 100만 행)별 003·004·005의 job·stage 수, input bytes·records, 벽시계 시간 (Spark UI)
- 실제 Bronze Delta의 파일·파티션 수와 `limit` 조기 종료 여부
- Python UDF 2개의 비용, Delta staging·게시·`DESCRIBE HISTORY` 시간
- 의미 대상 컬럼 수 증가에 따른 005의 재계산 비용과 캐시·단일 staging 효과
- 병렬 실행 시 Profiling과 DQ의 용량 경합

### 2-6. 검증 케이스

| # | 케이스 | 기대 |
| --- | --- | --- |
| S1 | 정상 이메일 컬럼, **표본 밖** 형식 오류 1건 | 컬럼 확정, Profiling `invalid` 1, DQ FAIL → quarantine |
| S2 | 표본 **안** 오류, 작은 파일 | 컬럼 판정이 오류 1건에 좌우되지 않음 |
| S3 | 표본 0행 / 표본에 해당 컬럼 값 없음 | 정한 최소 증거 정책대로 |
| S4 | 희소 이메일 컬럼 | 〃 |
| S5 | 이름 근거 없는 이메일 컬럼 | `CANDIDATE` 이하, DQ 미적용 |
| S6 | 이름 근거 컬럼이 여러 개 | 보충 action 수 확인 |
| S7 | Profiling 병합 전후 | 건수 동일, `total = null + blank + standard + normalizable + invalid` |
