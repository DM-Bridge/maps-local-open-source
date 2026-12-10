# Gold 적재 (`PL_GOLD_LOAD`)와 웹·백엔드 호출 계약

매핑 실행(`PL_MAPPING`)은 Candidate와 Quarantine까지 저장하고, 최종 Gold는 별도 실행(`PL_GOLD_LOAD`)이 적재한다. 매핑 실행 자체는 [mapping-run.md](mapping-run.md)를 본다.

- **상태:** 구현됨. 로컬 Spark와 **메모리 저장소 대체물**로만 확인했다. Delta 쓰기, Fabric 실행, 백엔드 연동은 **검증하지 않았다**(6절).
- **배포 선행 조건:** 5절의 백엔드 계약 변경. 반영 전에는 `PL_GOLD_LOAD`가 승인 단계에서 실패하고, `PL_MAPPING`의 완료 보고가 거부될 수 있다.

## 1. 흐름과 저장 위치

| 단계 | 호출 | 쓰는 테이블 |
| --- | --- | --- |
| 매핑 실행 버튼 | `PL_MAPPING` → `007_mapping_run_blk` | `LH_MAPS_GOLD__candidate.mapping_{target}`, `LH_MAPS_GOLD__quarantine.mapping_quarantine`, META `mapping.mapping_run`, `mapping.mapping_run_stage_event`, `mapping.mapping_row_issue` |
| Gold 적재 버튼 | `PL_GOLD_LOAD` → `008_gold_load_blk` | `LH_MAPS_GOLD__dbo.{target}`, `LH_MAPS_GOLD__dbo.gold_record_lineage`, META `mapping.gold_load_run`, `mapping.mapping_run_stage_event` |

테이블 이름은 `mapping_config.py`의 잠정 상수다.

- Candidate 이름에 `mapping_` 접두사를 둔 이유: `Baseline` 매핑 노트북이 `LH_MAPS_GOLD__candidate.{target}`을 다른 컬럼 구조로 쓴다.
- Candidate 컬럼: `mapping_run_id`, `idempotency_key`, `target_table`, `source_record_id`, `disposition`(`PASSED`/`WARNED`), `mapping_release_id`, `target_model_revision`, `package_sha256`, `file_id`, `batch_id`, `silver_snapshot_id`, `created_at`, 그리고 Target 컬럼(PK 포함). 타깃 스키마는 `package_sha256`이 가리키는 릴리스 패키지로 확인한다.
- Candidate는 insert-only이고 삭제하지 않는다. 새 릴리스에서 컬럼이 늘면 추가하고, 같은 컬럼의 타입이 바뀌면 `CANDIDATE_TABLE_SCHEMA_MISMATCH`로 매핑 실행을 중단한다(자동 변환 없음).
- Candidate와 Quarantine에는 실제 값이 들어가므로 접근 권한을 제한해야 한다.

## 2. 호출 방법

| 파이프라인 파라미터 | 필수 | 값 |
| --- | --- | --- |
| `mapping_run_id` | 예 | 적재할 매핑 실행 ID. 백엔드는 매핑 completion의 `mappingRunId`로 받는다(5절). 최신 실행을 자동 선택하지 않는다 |
| `request_json` | 예 | **그 매핑 실행에 보낸 요청과 같은 본문**([mapping-run.md](mapping-run.md) 3절). 지문이 다르면 거부 |

`authorization_mode`는 `SQL`로 고정이고 호출자가 바꿀 수 없다. 파라미터 예시(합성 값):

```json
{
  "mapping_run_id": "7f0c2f0e-5b0a-5d0e-9a51-1d2c3b4a5e6f",
  "request_json": "{\"file_id\":\"in-001\",\"batch_id\":\"<batch-uuid>\",\"silver_snapshot_id\":\"silver-snapshot-7\",\"source_schema_id\":\"schema-001\",\"source_schema_sha256\":\"<sha256>\",\"dq_run_id\":\"dq-001\",\"dq_rule_revision\":\"dq-r4\",\"mapping_release_id\":\"<release-uuid>\",\"mapping_revision\":\"<revision>\",\"target_model_id\":\"target-model-001\",\"target_model_revision\":\"<revision>\",\"idempotency_key\":\"stable-logical-request-key\"}"
}
```

Fabric 작업 실행 API의 URL·인증과 파라미터 전달 형식은 이 저장소에서 확인하지 못했다.

`PL_GOLD_LOAD`는 `Gold_Load`가 성공하면 `Target_Export`로 타깃별 CSV를 내보낸다([target-export.md](target-export.md)). 종료 값에는 내보내기에 넘기는 `customer_id`, `batch_id`가 함께 있다. 내보내기가 실패하면 적재가 성공했어도 파이프라인은 실패로 끝나므로, 적재 상태는 `gold_load_run.status`로 판단한다.

## 3. 적재 가능 상태

| `mapping_run.status` | 의미 | Gold 적재 |
| --- | --- | --- |
| `CANDIDATE_READY` | Candidate 저장·대사 완료, 격리 0 | 가능 |
| `CANDIDATE_READY_WITH_QUARANTINE` | 저장·대사 완료, 격리 있음 | 가능(Candidate 행만) |
| `RUNNING`, `FAILED` | 저장 미완료 | `MAPPING_RUN_NOT_LOADABLE` |
| `SUCCEEDED`, `COMPLETED_WITH_QUARANTINE` | **이전 엔진**의 실행. 매핑 안에서 Gold까지 적재했고 Candidate가 없다 | `MAPPING_RUN_NOT_LOADABLE` |

매핑 완료는 Gold 적재 완료가 아니다. `mapping_run.gold_write_count`는 새 실행에서 NULL이고, Candidate 건수는 `details_json.candidate_write_count`다. Gold 적재 여부는 `gold_load_run`에서 `mapping_run_id`로 조회한다(`status`: `RUNNING`, `GOLD_LOADED`, `NOTHING_TO_LOAD`, `FAILED`, `ROLLBACK_REQUIRED`). `GOLD_LOADED`만 적재 완료다.

## 4. 처리 순서와 결과

1. 요청·`mapping_run_id` 확인(지문, 상태, 승인 방식). 여기서 거부되면 `gold_load_run` 행이 없다.
2. 이미 완료된 적재가 있으면 `ALREADY_LOADED` 반환.
3. 승인 조회 → 매핑 실행이 쓴 패키지 해시와 일치 확인 → Target 계약 해석.
4. 모든 Target의 Candidate 대사(건수, 패키지 해시, PK null·중복)와 기존 Gold 검사(컬럼·타입, 이번에 병합할 PK의 중복 행). 하나라도 실패하면 Gold에 아무것도 쓰지 않는다.
5. Gold가 없는 Target 테이블을 릴리스 스키마(타입, `nullable`)로 먼저 생성한다.
6. 모든 Target 테이블의 현재 Delta 버전을 `gold_load_run.details_json`에 기록한다(롤백 저널, `rollback=PENDING`).
7. Target마다 부모→자식 순서로 승인 재확인 → PK `MERGE`. 각 커밋의 `userMetadata`에 이 시도의 태그를 남긴다.
8. 끼어든 커밋이 없는지 확인한 뒤 **모든 Target의 lineage를 한 번의 커밋으로** 기록한다. 이 커밋이 적재 확정이다.

| 상황 | 파이프라인 | 응답 / 기록 |
| --- | --- | --- |
| 적재 완료 | 성공 | `GOLD_LOADED`, `gold_load_run_id`, `candidate_count`, `gold_write_count`, `targets[]`(`LOADED`/`NO_CANDIDATE_ROWS`) |
| Candidate 0건 | 성공 | `NOTHING_TO_LOAD`. Gold 테이블을 만들지 않는다. 승인 검사는 한다 |
| 완료된 실행 재호출 | 성공 | `ALREADY_LOADED`, `result_status`, 기존 `gold_load_run_id`·건수. 쓰기 없음. 승인을 다시 조회하지 않는다(SQL 모드에서는 claim과 completion 호출은 한다) |
| 저장 미완료·다른 요청·없는 ID | 실패 | `MAPPING_RUN_NOT_LOADABLE` / `MAPPING_RUN_REQUEST_MISMATCH` / `MAPPING_RUN_NOT_FOUND`. 이력 행 없음 |
| 승인 거부·조회 불가(첫 검사) | 실패 | `gold_load_run` `FAILED`, 해당 승인 코드. Gold 쓰기 없음 |
| 생성 키(`GENERATE_ID`)가 Gold에 이미 있고, 그 키의 lineage가 모두 같은 `source_record_id`·같은 `silver_snapshot_id`가 아님(lineage 없음 포함) | 실패 | `GOLD_TABLE_KEY_VIOLATION`. 게이트에서 검사하고, 저널 이후 `MERGE` 직전에 다시 검사한다. 그 키로 `MERGE`하지 않고 이미 반영한 Target은 롤백 |
| 적재 도중 승인 변경 | 실패 | `AUTHORIZATION_CHANGED_DURING_RUN`. 모든 Target 롤백 |
| Candidate 불일치 | 실패 | `CANDIDATE_MISMATCH` |
| Gold 구조·키 문제 | 실패 | `GOLD_TABLE_SCHEMA_MISMATCH` / `GOLD_TABLE_KEY_VIOLATION` |
| 확정 전 실패(MERGE, lineage 등) | 실패 | `FAILED`, `details_json.rollback=ROLLED_BACK`. 모든 Target이 적재 전 데이터로 돌아간다. 같은 파라미터로 재호출 |
| 적재 중 다른 커밋 발생 | 실패 | `GOLD_CONCURRENT_COMMIT` 또는 `ROLLBACK_BLOCKED`. 아래 롤백 불가 |
| 롤백 불가·롤백 실패 | 실패 | `ROLLBACK_REQUIRED`, `ROLLBACK_BLOCKED`/`ROLLBACK_FAILED`. **Gold에 일부만 반영돼 있을 수 있다** |
| 다른 실행의 미복구 적재가 같은 테이블에 있음 | 실패 | `GOLD_ROLLBACK_PENDING`. 오류에 적힌 `mapping_run_id`의 적재를 먼저 다시 실행 |

**재시도:** 자동 재시도는 없다. 새 시도는 먼저 같은 매핑 실행의 `rollback=PENDING` 시도를 정리한다. lineage 커밋이 있으면 `GOLD_LOADED`로 확정하고 `ALREADY_LOADED`를 반환하며, 없으면 롤백한 뒤 처음부터 적재한다. 롤백은 Gold를 이전 상태로 되돌릴 뿐이라 승인을 다시 조회하지 않는다.

### 타깃 간 원자성의 범위

Lakehouse Delta는 테이블 하나 단위로만 커밋하므로 **트랜잭션이 아니라 보상(RESTORE)** 으로 "모두 반영 또는 모두 취소"를 맞춘다.

| 보장 | 보장하지 않음 |
| --- | --- |
| 실패가 처리되면 모든 Target의 데이터가 적재 전 버전으로 돌아간다 | 적재 중과 롤백 전에는 일부 Target만 반영된 상태를 읽을 수 있다 |
| 강제 종료된 적재는 같은 매핑 실행의 다음 시도가 먼저 복구한다 | 아무도 다시 실행하지 않으면 일부 반영 상태가 남는다(자동 감시 없음) |
| 이 시도가 만들지 않은 커밋이 있는 테이블은 되돌리지 않는다(남의 데이터를 지우지 않음) | 그 경우 원자성은 깨지고 수동 조치가 필요하다 |
| lineage가 있으면 적재 전체가 확정된 것이다 | 이번 적재가 새로 만든 Gold 테이블은 실패해도 빈 테이블로 남는다 |

- 롤백 전 커밋 확인과 `RESTORE` 사이에 다른 커밋이 들어오면 막지 못할 수 있다. **같은 Gold 테이블을 쓰는 작업(다른 적재, 수동 수정, 다른 파이프라인)은 직렬화해야 한다.**
- `OPTIMIZE`·`VACUUM` 커밋은 데이터 변경이 아니므로 끼어든 커밋으로 보지 않는다. `VACUUM`이 저널의 버전 파일을 지우면 롤백이 실패한다.
- `ROLLBACK_REQUIRED` 수동 조치: `details_json.tables`의 `table`·`pre_version`과 `DESCRIBE HISTORY`를 대조해 데이터를 정리한 뒤, 담당자가 해당 행의 `details_json.rollback`을 `ROLLED_BACK`으로 바꾼다. 바꾸기 전에는 그 테이블의 적재가 계속 거부된다.

## 5. 필요한 백엔드 계약 변경

기존 승인 계약은 매핑 실행 하나의 claim → authorization → completion이고, `authorization_ref`가 claim에 묶여 있다. 두 단계를 지원하려면 다음이 필요하다. **백엔드 코드는 저장소 밖이라 구현·확인하지 않았다.**

1. **매핑 completion의 상태 값 변경:** `SUCCEEDED`/`COMPLETED_WITH_QUARANTINE` 대신 `CANDIDATE_READY`/`CANDIDATE_READY_WITH_QUARANTINE`이 온다. 백엔드는 이를 "매핑 저장 완료, Gold 미적재"로 처리해야 한다. (이전 완료 키를 재전송하면 이전 값이 올 수 있다.) 성공 completion에는 `mappingRunId`가 함께 온다(`dispatchId`, `claimId`, `status`, `mappingRunId`). 백엔드는 이를 저장해 Gold 적재 버튼에 사용한다. `FAILED` completion에는 없다.
2. **Gold 적재 버튼의 dispatch 생성**과 아래 세 API(`/api/internal/mapping-execution/{batchId}/{releaseId}/…`, 기존과 같은 인증).

| action | 요청 | 응답 |
| --- | --- | --- |
| `gold-load/claim` | `claimId`, `mappingRunId`, `request` | `dispatchId`, `mappingRunId`, `request`(받은 값 그대로), `customerId` |
| `gold-load/authorization` | `dispatchId`, `claimId`, `mappingRunId`, `request` | 기존 `ReleaseAuthorization` 필드 전체. `authorization_ref` = 이 claim의 `claimId`, `package_uri`·`package_sha256`은 매핑 실행과 같은 릴리스, `required_target_set_applicable` = true. Gold 쓰기마다 다시 호출되므로 claim이 끝날 때까지 응답해야 한다 |
| `gold-load/completion` | `dispatchId`, `claimId`, `mappingRunId`, `status`(`GOLD_LOADED`/`NOTHING_TO_LOAD`/`FAILED`), 실패 시 `code` | 기존 completion과 같음 |

3. **상태 유지:** 매핑 완료 후에도 같은 릴리스를 Gold 적재에 승인할 수 있어야 한다. 그 사이 철회하면 적재가 거부된다.
4. **직렬화:** 같은 Gold 테이블을 쓰는 적재를 동시에 보내지 않는다(롤백 안전성의 전제). Fabric 코드는 동시 실행을 완전히 막지 못한다.
5. **실패 코드 처리:** `ROLLBACK_BLOCKED`, `ROLLBACK_FAILED`, `GOLD_ROLLBACK_PENDING`을 운영자에게 알린다.

Silver snapshot과 타입 프로파일 일치는 매핑 실행의 게이트이며 Gold 적재에서 다시 검사하지 않는다. 적재 대상은 그 게이트를 통과해 저장된 Candidate다.

## 6. 한계와 Fabric에서 확인할 항목

**남은 동작(알고 사용해야 함):**

- **NULL 덮어쓰기:** 릴리스에서 매핑되지 않은 컬럼은 Candidate에 NULL로 저장되고, 기존 `MERGE`(`whenMatchedUpdateAll`)가 같은 PK의 기존 Gold 값을 NULL로 바꾼다. 이번에 바꾸지 않았다.
- **적재 순서:** 나중에 적재한 실행이 이긴다. 두 단계가 분리돼, 오래된 매핑 실행을 늦게 적재하면 새 값을 덮는다. 순서 검사는 없다.
- 타깃 간 원자성은 4절의 보상 방식 범위까지만 보장한다.
- 자식의 FK는 매핑 시점의 "이번 실행의 부모 Candidate + 기존 Gold"로 검사한다. 적재 시점에는 다시 검사하지 않는다(부모를 먼저 적재한다). 부모를 Candidate로 인정받은 자식이 있으므로 같은 실행을 통째로 적재해야 한다.
- 릴리스에 없는 컬럼이 기존 Gold에 있을 때의 Delta `MERGE` 동작은 확인하지 않았다.

**Fabric 검증 항목:**

1. `DeltaTable.createIfNotExists`의 테이블 생성(schema-enabled Lakehouse의 `candidate`·`dbo`, `NOT NULL`), `ALTER TABLE ADD COLUMNS`.
2. Candidate·Quarantine·lineage의 insert-only `MERGE`와 Gold PK `MERGE`의 재실행 결과.
3. `008_gold_load_blk`·`PL_GOLD_LOAD` Git 동기화, Built-in Resources, `MAPS_EXECUTION_*` 환경 변수와 Key Vault 접근.
4. 백엔드 API 5절, 종료 값(`exitValue`), 실패 시 활동 상태.
5. 데이터 양에 따른 Candidate 대사·Gold 키 중복 검사의 처리 시간.
6. **롤백의 전제(먼저 확인):** `spark.databricks.delta.commitInfo.userMetadata`가 `MERGE`·`RESTORE` 커밋의 `DESCRIBE HISTORY`에 남는지, `RESTORE`의 `operationParameters.version`, 자동 compaction 커밋의 `operation` 이름, `restoreToVersion` 권한. `userMetadata`가 남지 않으면 모든 적재가 `GOLD_CONCURRENT_COMMIT`/`ROLLBACK_BLOCKED`가 되고 Gold에 일부 반영 상태가 남으므로, 확인 전에는 실제 데이터에 실행하지 않는다.

로컬에서 승인 없이 확인하려면 `008_gold_load_blk`를 `DEV_FIXTURE`로 직접 실행한다(조건은 매핑 노트북과 같음, 전용 파이프라인은 만들지 않았다). `DEV_FIXTURE`로 만든 매핑 실행만 `DEV_FIXTURE`로 적재할 수 있다.
