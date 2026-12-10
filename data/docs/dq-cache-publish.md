# DQ 전체 행 스테이징 쓰기 제거 실험

대상은 개발용 `fabric/Development_bolyun/005_dq_run_blk.Notebook`이다. 기준선은 `origin/develop` `c25af99`(`dq_check_result` 통합 `b90456b`, 병합 `4791aab` 포함)이고, 작업 브랜치는 `refactor/dq-remove-staging-write`다. 배포 기준 `Data_Pipeline_Validation/technical_dq`, `src/data_pipeline`, `006_silver_load_blk`는 바꾸지 않았다.

아래 측정과 검증은 **로컬 Windows(PySpark 3.5.3 + Delta 3.2.1)** 결과다. `WS_MAPS_DEV`에서는 아직 확인하지 않았다.

**요약:** 결과는 기준선과 같고 쓰기는 5회에서 4회로 줄었으며 로컬 30만 행 전체 시간은 546초에서 91초가 됐다. 메모리가 아주 부족한 조건에서는 실험 버전에만 메모리 부족 태스크 실패가 있었다. [채택 의견](#채택-의견)은 `WS_MAPS_DEV` 확인을 전제로 한 조건부 채택이다.

성능·동일성 측정은 `c25af99`를 기준으로 했다. PR 전에 `develop` `e17f590`(#82~#84와 Fabric 커밋 1건)까지 반영했으며, 이 사이에 005, 006, `docs/technical-dq.md`는 바뀌지 않았다. 반영 후 테스트 결과는 [기존 테스트](#기존-테스트)에 있다.

## 동작

| 단계 | 기준선 | 실험 |
| --- | --- | --- |
| 입력 | `spark.table(bronze)` (실행할 때마다 최신 버전) | 시작 시점의 Delta 버전 고정 (`read_pinned_table`) |
| 판정·정제·재검사 | 집계·저장 때마다 다시 계산 | `persist(MEMORY_AND_DISK)` 후 집계 한 번으로 구체화 |
| Candidate·격리 분기 | 스테이징 Delta 쓰기 → 재조회 | 같은 캐시를 `quarantine` 플래그로 분기 |
| 게시 전 건수 검증 | 스테이징 재조회 결과 | 캐시 결과 |
| 게시·게시 검증·이력 | 격리 → Candidate → 커밋 버전 확인 → `CANDIDATE_PUBLISHED` | 동일 |
| 정리 | 성공·실패 시 스테이징 `DROP TABLE` | `finally`에서 `unpersist(blocking=True)` |

- 캐시에는 빈 행 표시, 격리 플래그, 시도 번호를 포함한 판정 결과를 담는다. 원본·정제 임시 값은 담지 않는다.
- 시도 번호 열은 같은 세션의 동시 시도가 Spark 계획 캐시를 공유하지 않도록 넣으며, 어떤 테이블에도 쓰지 않는다.
- `STAGING_WRITE` 실패 단계는 없어졌다. 판정·구체화 실패는 `TECHNICAL_DQ`로 기록된다.
- `ensure_candidate_schema`는 `PUBLISH_START` 단계로 옮겼다.
- 캐시 해제 실패는 로그만 남기고 실행 결과를 바꾸지 않는다.

### 스테이징의 이전 역할

기준선에서 스테이징은 판정 결과를 한 번 구체화해 Candidate와 격리를 나누고, 게시 전 건수를 확인하고, 두 쓰기의 원본이 되는 용도였다. **실패 복구에는 쓰이지 않았다.** 성공·실패 모두에서 삭제됐고, 재시도는 Bronze에서 다시 계산했으며, `006`은 읽지 않았다.

### 재계산 일관성

캐시 블록이 유실되면 Spark는 원래 계획으로 다시 계산한다. 결과가 같으려면 다음이 필요하다.

- 입력: Bronze Delta 버전을 고정한다. 고정하지 않으면 실행 중 Bronze가 바뀔 때 재계산 결과가 달라진다.
- `record_id`: Bronze에 저장된 열(`__maps_meta_record_id`)을 읽는다. 실행 중에 만들지 않는다.
- 규칙: 005의 규칙 코드에는 현재 시각·난수에 의존하는 판정이 없다. `current_timestamp`는 상세·격리의 기록 시각에만 쓰며 캐시에 포함되지 않는다.

고정한 버전의 파일이 실행 중에 `VACUUM`으로 삭제되면 재계산은 실패하고 시도는 게시되지 않는다.

### 판정 재실행 비용

| 항목 (12열 입력, 의미 타입 3열) | 기준선 | 실험 |
| --- | --- | --- |
| 값 하나당 정제 UDF 호출 | 14.94회 | 1.00회 |
| 의미 규칙 상세 계획 | 의미 대상마다 Bronze 스캔 + 정제 UDF 재실행 (3개 분기) | 3개 분기 모두 `InMemoryTableScan` |

1천 행 입력의 실행 계획에서, 실험 버전의 계획에 보이는 `BatchEvalPython`은 `InMemoryRelation` 아래(캐시를 만드는 계획)에만 있었다. 같은 확인 실행에서 기준선은 `Code grows beyond 64 KB`로 인한 whole-stage codegen 대체가 15회 기록됐고 실험 버전은 0회였다.

## 쓰기 횟수

| 대상 | 기준선 | 실험 |
| --- | --- | --- |
| 전체 행 스테이징 테이블 | 쓰기 1회 + `DROP` 1회 | 없음 |
| `dq_check_result` | 1 | 1 |
| `dq_semantic_detail` (의미 대상이 있을 때) | 1 | 1 |
| 격리 테이블 | 1 | 1 |
| Candidate | 1 | 1 |
| `dq_run_history` MERGE (성공 시) | 3 | 3 |
| 실행당 `saveAsTable` 합계 | **5** | **4** |

삭제 직전의 `DESCRIBE HISTORY`로 센 스테이징 커밋은 기준선 1, 실험 0이다.

## 동일성

같은 Bronze 테이블과 규칙 버전으로 두 버전을 실행해 Candidate(스키마·nullable·값, 게시 버전 기준), 격리, `dq_check_result`, `dq_semantic_detail`, 실행 이력(시각 제외), `006` Silver 결과를 비교했다. 6개 시나리오가 모두 같았다.

| 시나리오 | 입력 | Candidate | 격리 | 빈 행 |
| --- | ---: | ---: | ---: | ---: |
| 정상 | 3,000 | 3,000 | 0 | 0 |
| 일부 격리 | 3,000 | 2,580 | 300 | 120 |
| 전량 격리 | 200 | 0 | 200 | 0 |
| 전량 빈 행 | 200 | 0 | 0 | 200 |
| 일반 규칙만 | 3,000 | 2,880 | 0 | 120 |
| Candidate 쓰기 실패 후 재시도 | 3,000 | 2,580 | 300 | 120 |

## 성능

`local[4,8]`, 드라이버 2GB, 12열 생성 데이터(격리 10%, 빈 행 4%). 워밍업 1회를 빼고 각 3회의 중앙값(초)이며 실행 순서를 번갈았다. 소켓 오류나 실패 태스크가 있는 표본은 버리고 다시 측정했다.

| 행 수 | 버전 | 판정·캐시 구체화 | Delta 저장 | 게시 검증 | 전체 (범위) |
| ---: | --- | ---: | ---: | ---: | --- |
| 1,000 | 기준선 | 39.4 | 37.8 | 6.7 | 83.9 (81.9–85.9) |
| 1,000 | 실험 | 6.7 | 22.0 | 5.5 | 34.4 (33.8–34.7) |
| 300,000 | 기준선 | 407.8 | 128.6 | 9.9 | 546.3 (465.9–580.3) |
| 300,000 | 실험 | 42.7 | 35.6 | 11.0 | 91.2 (84.4–92.9) |

- "판정·캐시 구체화"는 `prepare_candidate_rows` 시간, "Delta 저장"은 저장 호출(이력 MERGE 포함, 기준선은 스테이징 쓰기·삭제 포함), "게시 검증"은 나머지다. 캐시 해제는 0.01초 미만이다.
- 기준선의 "Delta 저장"에는 저장 중에 다시 실행되는 판정 비용이 섞여 있다.

| 쓰기별 중앙값(초), 300,000행 | 기준선 | 실험 |
| --- | ---: | ---: |
| 스테이징 | 46.1 | 없음 |
| `dq_semantic_detail` | 55.4 | 4.5 |
| `dq_check_result` | 5.9 | 6.4 |
| 격리 | 1.6 | 1.6 |
| Candidate | 2.2 | 2.2 |

줄어든 시간은 스테이징 쓰기 하나보다 훨씬 크다. 대부분은 판정을 반복 실행하지 않게 된 효과다.

**이 배율은 Fabric에 그대로 적용하면 안 된다.** Windows 로컬 PySpark는 Python 워커를 재사용(fork)하지 못해 UDF 재실행 비용이 크게 나온다. 쓰기 횟수와 판정 반복 실행이 없어지는 점은 코드 구조에서 나오지만, 소요 시간은 `WS_MAPS_DEV`에서 다시 재야 한다.

## 캐시 크기·디스크·spill

| 조건 (300,000행, 실험 버전) | 캐시 메모리 | 캐시 디스크 | 실행 spill (메모리 / 디스크) | 실패 태스크 | UDF 호출/값 | 전체(초) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 드라이버 2GB (3회) | 61.3MB | 0 | 0 / 0 | 유효 표본은 0 | 1.00 | 91.2 |
| 드라이버 1GB, `memory.fraction=0.1`, 통합 메모리 약 76MB (1회) | 46.0MB | 15.3MB | 20.4MB / 1.8MB | 0 | 1.00 | 90.9 |

두 조건 모두 4/4 파티션이 캐시에 있었다. 메모리가 부족하면 캐시 일부가 디스크로 내려갔고 판정은 다시 실행되지 않았다(`MEMORY_AND_DISK`). 줄인 메모리 조건은 이 PC의 로컬 디스크에서 1회씩 측정한 값이며 실행자 손실은 포함하지 않는다.

### 메모리가 아주 부족한 조건

드라이버 1GB, `memory.fraction=0.05`(통합 메모리 약 38MB, 캐시 61MB보다 작음), 동시 태스크 4개, 300,000행, 각 1회.

| 버전 | 캐시 메모리 / 디스크 | spill (메모리 / 디스크) | 측정 실행의 실패 태스크 | 메모리 부족 오류 | UDF 호출/값 | 전체(초) |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 기준선 | 캐시 없음 | 6.6MB / 0.7MB | 4 | 0 | 14.94 | 798.6 |
| 실험 | 15.3MB / 46.0MB | 22.6MB / 1.9MB | 3 | 3 | 1.00 | 82.4 |

- 실험 버전의 실패는 해시 집계의 `SparkOutOfMemoryError`였다. 캐시가 집계가 쓸 저장·실행 공유 메모리를 차지한 영향으로 본다. 기준선의 실패는 Windows 소켓 오류였다.
- 태스크 재시도로 실행은 성공했고 건수도 같았다. 이 로컬 설정은 태스크를 최대 8번 시도하며 Spark 기본값(`spark.task.maxFailures=4`)보다 관대하다. 시도 횟수를 넘기면 실행이 실패한다. 이 경우 시도는 게시되지 않는다.
- 같은 설정의 반복 측정(중단함)에서도 실험 버전 차례에 같은 오류가 반복됐다.
- 일부러 만든 극단적인 설정이다. Fabric 노드에서 발생하는지는 `WS_MAPS_DEV`에서 확인해야 한다.

## 실패·재시도

`tests/test_dq_cache_publish.py`(16건, 실제 DQ·`006` 코드와 로컬 Delta)가 통과했다. 아래 표의 위 다섯 시나리오는 이전에 성공한 시도가 있는 상태에서 실행했고, 실패 직후 `006` 적재와 `current_quarantine`이 모두 거부하는지, Silver에 새 커밋이 없는지, 캐시가 해제됐는지 확인한 뒤 다음 `attempt_no`로 재시도했다.

| 실패 지점 | 남는 상태 | 노출 | 재시도 |
| --- | --- | --- | --- |
| 의미 상세 쓰기 | `FAILED` / `NOT_PUBLISHED` | 차단 | 다시 계산해 게시·Silver 적재 |
| 격리 쓰기 | `FAILED` / `PUBLISH_INCOMPLETE` | 차단 | 같음 |
| 격리 후 Candidate 쓰기 | `FAILED` / `PUBLISH_INCOMPLETE`, 격리 행은 남음 | 차단 | 같음 |
| 게시 검증 | `FAILED` / `PUBLISH_INCOMPLETE` | 차단 | 같음 |
| Candidate 후 최종 게시 | `FAILED` / `PUBLISH_INCOMPLETE`, Candidate 커밋은 남음 | 차단 | 같음 |
| 최종 게시와 실패 기록 모두 | `RUNNING` / `PUBLISHING` | 차단 | 별도 확인 (노출 차단까지) |
| 판정 중 (`record_id` 중복) | `FAILED`, Candidate 없음 | 차단 | 해당 없음 |
| 캐시 해제 실패 | 성공 상태 유지 | 정상 | 해당 없음 |

- 재시도에서 정제 UDF 호출 수가 `행 수 × 열 수`로, 실패한 시도의 결과를 재사용하지 않고 다시 계산했다.
- 캐시 파티션 일부를 지우고 Bronze를 덮어쓴 경우에도 고정 버전에서 다시 계산해 원래 입력의 결과를 게시했다.
- 같은 파일의 `attempt_no` 2·3 동시 실행에서 각 시도가 자신의 커밋 버전과 캐시를 유지했다. 두 Candidate 커밋 순서는 테스트가 강제했다.
- 차단은 `dq_run_history`를 거치는 읽기에 대한 것이다. Candidate 테이블의 최신 버전을 직접 읽으면 게시되지 않은 행이 보일 수 있다(기준선과 동일). 웹 조회는 게시 완료 시도와 `candidate_delta_version`을 기준으로 해야 한다.

## 기존 테스트

변경한 워크트리와 변경 전 `c25af99`에서 같은 모듈을 실행했다. 소켓 오류로만 실패한 테스트는 다시 실행했다(기준선의 의미 타입 테스트 3건은 별도 재실행에서 통과).

| 모듈 | 테스트 | 기준선 실패 | 실험 실패 |
| --- | ---: | ---: | ---: |
| `test_dq_check_result` | 11 | 0 | 0 |
| `test_dq_fabric_storage` | 9 | 0 | 0 |
| `test_semantic_types` | 26 | 0 | 0 |
| `test_technical_dq_rules` (1건 건너뜀) | 7 | 0 | 0 |
| `test_silver_load` | 38 | 1 | 1 |
| `test_parse_failure_policy` | 14 | 1 | 1 |
| `test_notebook_builtin_resource_sync` | 11 | 3 | 3 |

실패 5건은 양쪽에서 같은 테스트이며 이번 변경 전부터 있었다(개발본과 `src`·배포본의 차이, `bronze_load` 모듈 속성 오류). `test_bronze_schema` 7건은 실험 워크트리에서 통과했다. 새 테스트 `test_dq_cache_publish` 16건은 통과했다. 전체 테스트 디렉터리를 실행한 것은 아니다.

`develop` 반영 후: `213e618` 위에서 위 모듈과 `test_bronze_schema`, `test_dq_cache_publish`를 다시 실행해 139건 중 실패는 같은 5건이었다(실패 모듈은 `develop`에서도 실행해 비교). 이후 `e17f590`(매핑 내보내기) 반영 뒤에는 `test_notebook_builtin_resource_sync`(12건, 같은 3건 실패)와 `test_bronze_schema`(7건 통과)만 다시 실행했다.

## 남은 위험

기준선에도 있던 것:

- 같은 `(dq_run_id, attempt_no)`가 동시에 실행되면 토큰과 이력 행이 겹쳐 게시 검증이 실패하거나 상태가 섞일 수 있다.
- Candidate 커밋 뒤 실패한 시도의 `attempt_no`를 명시해 다시 쓰면 토큰 커밋이 2개가 되어 실패한다.
- Candidate 덮어쓰기에는 쓰기 재시도가 없어, 같은 파일의 두 커밋이 정확히 겹치면 한쪽이 `PUBLISH_INCOMPLETE`가 된다.
- 최종 게시에 실패한 행에 `candidate_delta_version`이 남을 수 있다. 상태가 `FAILED`라 적재 대상은 아니다.

실험에서 달라지는 것:

- 정제 값이 실행자 메모리·로컬 디스크 캐시에 잠시 존재한다(기준선은 Lakehouse의 임시 테이블).
- 게시가 끝날 때까지 캐시가 실행자 저장 공간을 쓴다. 큰 파일이나 High Concurrency 세션에서는 디스크 사용·재계산이 늘고, 메모리가 아주 부족하면 집계 태스크가 메모리 부족으로 실패할 수 있다.
- 실행자를 잃으면 해당 파티션의 판정을 다시 계산한다.
- Bronze에 `DESCRIBE HISTORY` 조회가 1회 추가된다.

## `technical_dq`와의 차이

`Data_Pipeline_Validation/technical_dq`(`src/data_pipeline/dq`)는 스테이징 → 재조회 건수 → 규칙·의미 결과의 개별 쓰기 → 스테이징에서 Candidate 재작성 구조이며 격리와 게시 버전 귀속이 없다. 이번 변경은 영향이 없다. 적용하려면 별도 작업과 검증이 필요하다.

## `WS_MAPS_DEV` 확인 절차

1. 005의 Built-in Resources(`dq/dq_runner.py`, `dq/dq_orchestrator.py`, `dq/dq_repository.py`, `dq/semantic_dq.py`)와 노트북 본문이 실험 브랜치와 같은지 확인한다.
2. 작은 파일과 큰 파일을 골라 기준선 005와 실험 005를 같은 Bronze 버전·규칙 버전으로 실행한다. 결과 테이블을 공유하므로 기준선 결과를 먼저 별도 테이블로 복사한 뒤 실험을 실행한다. 재사용 판단에 걸리면 `attempt_no`를 명시한다.
3. `read_pinned_table`이 백틱 3부분 이름에서 동작하는지, 완료 로그의 `bronze_version`이 `DESCRIBE HISTORY`와 같은지 확인한다.
4. 두 실행의 Candidate(`VERSION AS OF candidate_delta_version`), 격리, `dq_check_result`, `dq_semantic_detail`을 시각 열을 빼고 `exceptAll` 양방향으로 비교한다.
5. `DESCRIBE HISTORY`와 Lakehouse 테이블 목록에서 실험 실행에 `__staging_` 테이블 쓰기가 없는지, Candidate 커밋의 `userMetadata`가 `maps-dq-candidate:{dq_run_id}:{attempt_no}`인지 확인한다.
6. Spark UI Storage 탭에서 캐시의 메모리·디스크 크기(실행 중), Stages에서 spill, 실패·재실행 태스크, 실행 후 캐시 해제를 확인한다.
7. 단계별 시간을 3회 이상 재고 노드 크기·실행자 수를 함께 기록한다.
8. 격리 쓰기 후 실패, Candidate 쓰기 후 실패를 개발용 파일로 재현하고(주입은 개발 사본에서만), `006`이 거부하는지와 다음 시도의 복구를 확인한다.
9. 게시한 시도로 `006`을 실행해 Silver 행 수·값이 Candidate와 같은지 확인한다.
10. 가능하면 같은 파일을 두 세션과 High Concurrency 세션에서 동시에 실행하고, 실행 중 실행자 손실도 확인한다.

## 채택 의견

**조건부 채택.** 개발용 005에 대해 PR로 올릴 만하며, 확정은 `WS_MAPS_DEV` 확인 뒤에 한다. 배포 대상 `technical_dq`에는 이 결과만으로 적용하지 않는다.

근거:

- 6개 시나리오에서 Candidate·격리·집계·상세·이력·Silver 결과가 기준선과 같았다.
- 스테이징 쓰기와 판정 반복 실행이 없어졌다.
- 로컬에서 시험한 실패 지점은 모두 게시 완료로 노출되지 않았고, 재시도는 Bronze에서 다시 계산해 복구됐다.
- 스테이징은 실패 복구에 쓰이지 않았으므로 제거해도 복구 방식이 달라지지 않는다.

다음 중 하나라도 `WS_MAPS_DEV`에서 나타나면 보류한다.

- 같은 입력에서 결과가 기준선과 다르다.
- 대표 크기의 파일에서 전체 시간이 줄지 않는다.
- 큰 파일이나 High Concurrency 세션에서 메모리 부족 실패가 생기거나, 재계산이 반복돼 절감분이 상쇄된다.
- `read_pinned_table`이 Lakehouse 이름에서 동작하지 않는다.
- 실패한 시도가 웹이나 `006`에 게시 완료로 보인다.

## 재현

```bash
# Java 17, pyspark 3.5.3, delta-spark 3.2.1
python -m unittest tests/test_dq_cache_publish.py

git archive c25af99 fabric/Development_bolyun | tar -x -C <baseline dir>
python tests/perf/compare_dq_cache.py equivalence --baseline <baseline dir> --rows 3000
python tests/perf/compare_dq_cache.py performance --baseline <baseline dir> --rows 1000 300000 --repeat 3
```
