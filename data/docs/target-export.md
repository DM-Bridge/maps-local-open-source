# 타깃 테이블 CSV 내보내기 (`Target_Export`)

Gold 적재 실행 하나가 Gold에 반영한 행을 타깃 테이블별 CSV 파일로 내보낸다. Gold와 Gold 적재 이력은 쓰지 않는다. Gold 적재 자체는 [gold-load.md](gold-load.md)를 본다.

- **상태:** 구현됨. 로컬 Spark와 **메모리 저장소·로컬 폴더 대체물**로만 확인했다. Delta `MERGE`, `notebookutils.fs`의 복사·이름 변경, OneLake, Fabric 실행, 웹 연동은 **검증하지 않았다**(8절).
- 소스: `src/data_pipeline/target_export/`, 노트북 `fabric/Development_bolyun/Target_Export.Notebook/`

## 1. 실행

`PL_GOLD_LOAD`가 `Gold_Load` 성공 후 `Target_Export`를 호출한다.

| 노트북 파라미터 | 파이프라인에서 넘기는 값 |
| --- | --- |
| `customer_id` | `@json(activity('Gold_Load').output.result.exitValue).customer_id` |
| `batch_id` | `@json(activity('Gold_Load').output.result.exitValue).batch_id` |
| `gold_load_run_id` | `@json(activity('Gold_Load').output.result.exitValue).gold_load_run_id` |
| `pipeline_run_id` | `@pipeline().RunId` |

- `gold_load_run_id`가 업무상 Gold 실행 ID다(`mapping.gold_load_run`). Fabric 실행 ID는 `gold_load_run.pipeline_run_id`와 `target_export.pipeline_run_id`에 남는다. 적재와 같은 파이프라인 실행이면 두 값이 같고, 내보내기만 다시 실행하면 `target_export` 쪽만 새 값이다.
- `customer_id`, `batch_id`는 `Gold_Load` 종료 값에 추가했다(`customer_id`는 백엔드 claim 응답 값).
- OneLake 루트는 파라미터가 아니라 `env/mapping_execution_dev.json` 또는 `ENV_MAPS_AI_Dev`의 `MAPS_EXECUTION_ONELAKE_ROOT`(`…/Files/pipeline`)에서 읽는다.
- **재시도:** `Target_Export` 노트북만 같은 파라미터로 다시 실행한다. Gold 적재는 필요 없다. 크기가 일치하는 기존 `AVAILABLE` 파일은 그대로 두고 나머지만 쓴다.
- 같은 `gold_load_run_id`의 내보내기를 동시에 실행하지 않는다(호출자가 직렬화).

## 2. 실행별 행을 정하는 방법

Gold(`LH_MAPS_GOLD__dbo.{target}`)는 PK `MERGE`로 누적되고 실행 컬럼이 없어 **읽지 않는다**. 대신 다음을 쓴다.

1. `gold_load_run`에서 지정한 `gold_load_run_id` 한 행과, 그 `mapping_run_id`의 `mapping_run`.
2. insert-only `candidate.mapping_{target}`의 `mapping_run_id` 행. `Gold_Load`는 이 행을 변환 없이 `MERGE`한다.
3. 대상마다 파일을 쓰기 전에 모두 확인한다. 하나라도 다르면 그 대상은 `EXPORT_ROWS_MISMATCH`이고 전체 테이블로 대체하지 않는다.
   - 행 수 = `gold_load_run.details_json`의 대상별 `candidate_count`
   - 모든 행의 `batch_id`, `file_id`, `package_sha256`이 이 실행의 값, `disposition`은 `PASSED`/`WARNED`
   - `gold_record_lineage`의 같은 실행·대상 행과 `source_record_id`가 정확히 대응(적재 확정의 증거)

따라서 파일은 **그 적재가 쓴 시점의 값**이다. 이후 실행이 같은 키를 바꿔도 파일은 달라지지 않는다. 격리 행은 Candidate에 없으므로 나가지 않고, `WARNED` 행은 Gold에 반영됐으므로 포함한다.

## 3. 범위 검증

| 확인 | 방법 | 실패 코드 (기록 없이 거부) |
| --- | --- | --- |
| Gold 실행 존재 | `gold_load_run_id` 정확히 1행 | `EXPORT_GOLD_RUN_NOT_FOUND` |
| 배치 | 입력 `batch_id` = `mapping_run.batch_id` | `EXPORT_BATCH_MISMATCH` |
| 고객 | `customers/{customer_id}/projects/{batch_id}/mapping_release/{release_id}/{package_sha256}.json`이 읽히고 해시가 일치. 이력에는 고객 ID가 없다 | `EXPORT_CUSTOMER_UNVERIFIED` |
| 적재 종료 | `RUNNING`이 아님 | `EXPORT_GOLD_RUN_NOT_FINISHED` |
| 이력 정합 | 대상 목록·건수가 릴리스와 일치 | `EXPORT_GOLD_RUN_INCONSISTENT` |

타깃 목록, 컬럼명, 컬럼 순서는 **적재가 고정한 릴리스 패키지**(`package_sha256`)에서 읽는다. 패키지에는 `targetVersion`과 `tableId`가 없어 `target_model/{targetVersion}/{targetDecisionId}/mapping-{mappingRevision}.json`에서 찾는다. 일치하는 문서가 정확히 1개가 아니면 두 값만 비우고 내보내기는 계속한다.

## 4. 파일

```
Files/pipeline/customers/{customer_id}/projects/{batch_id}/exports/{gold_load_run_id}/{TARGET}.csv
```

기존 전달 문서의 폴더 규약(`customers/{c}/projects/{b}/…`)을 따른다. 드라이버 로컬에서 파일 하나를 쓰고 `_staging/` 이름으로 올린 뒤 최종 이름으로 바꾸며, 크기를 확인한 다음에만 `downloadable=true`로 기록한다. Spark 파트 파일은 만들지 않는다. 빈 `_staging/` 폴더는 남을 수 있다.

| 항목 | 규칙 |
| --- | --- |
| 인코딩 | UTF-8, **BOM 없음** |
| 구분자·줄 끝 | `,` / CRLF, 헤더 1행 |
| 따옴표 | 필요할 때만 `"`로 감싸고 내부 `"`는 `""`. 필요: `,`, `"`, 개행 포함, 앞뒤 공백, 빈 문자열 |
| NULL / 빈 문자열 | NULL은 따옴표 없는 빈 필드, 빈 문자열은 `""` |
| BOOLEAN | `true` / `false` |
| INT, LONG | 10진수 |
| DOUBLE | 왕복 가능한 최단 표기(`15000000.0`, 매우 크거나 작으면 `1e+16`), `NaN`, `Infinity`, `-Infinity` |
| DATE | `yyyy-MM-dd` |
| TIMESTAMP | UTC `yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'` |
| 컬럼 | 승인된 이름과 순서. 시스템 메타 컬럼 없음 |
| 행 순서 | PK 오름차순 |

값은 바꾸지 않는다. `=`, `+`, `-`, `@`로 시작하는 문자열도 그대로이므로 스프레드시트에서 열면 수식으로 해석될 수 있다. BOM이 없어 Excel에서 직접 열면 한글이 깨질 수 있다.

## 5. 결과와 웹 조회

### `LH_MAPS_META__mapping.target_export` (잠정 이름)

(`gold_load_run_id`, `target_table`)당 1행.

| 컬럼 | 내용 |
| --- | --- |
| `target_table_id`, `target_table`, `target_version`, `target_model_revision` | 타깃 식별 |
| `gold_load_run_id`, `mapping_run_id`, `customer_id`, `batch_id`, `mapping_release_id`, `pipeline_run_id` | 실행 범위 |
| `status`, `downloadable` | 아래 상태. `downloadable`은 `AVAILABLE`만 true |
| `object_key`, `file_uri` | `AVAILABLE`에만 있음. `object_key`는 OneLake 루트 기준 상대 경로 |
| `row_count`, `file_size_bytes`, `file_sha256` | 내보낸 데이터 행 수(헤더 제외)와 파일 정보 |
| `error_code`, `error_detail` | 실패 사유(값 없음) |
| `attempt_no`, `updated_at` | 마지막으로 그 행을 쓴 시도 |

| `status` | 의미 | 조치 |
| --- | --- | --- |
| `PENDING`, `EXPORTING` | 아직 완료 안 됨. 실행이 중단됐으면 이 상태로 남는다 | 실행 중이 아니면 재실행 |
| `AVAILABLE` | 다운로드 가능 | - |
| `NO_ROWS` | 이 적재가 반영한 행 0건. **파일 없음**(헤더만 있는 CSV를 만드는 기존 정책이 없음) | - |
| `GOLD_LOAD_FAILED` | 적재가 `FAILED`/`ROLLBACK_REQUIRED` | Gold 적재부터 해결 |
| `EXPORT_FAILED` | Gold는 적재됨, 파일 생성 실패(`EXPORT_ROWS_MISMATCH`, `EXPORT_WRITE_FAILED`) | 원인 확인 후 내보내기 재실행 |

노트북 종료 값의 `status`는 `EXPORTED`, `NOTHING_TO_EXPORT`(성공)이고, `PARTIALLY_FAILED`, `FAILED`, `GOLD_LOAD_FAILED`면 결과를 기록한 뒤 **활동이 실패**한다(`EXPORT_INCOMPLETE`).

**주의:** `PL_GOLD_LOAD`는 Gold 적재가 성공해도 내보내기가 실패하면 실패로 끝난다. 웹은 Gold 적재 상태를 파이프라인 상태가 아니라 `gold_load_run.status`(또는 `gold-load/completion`)로, 파일 상태를 `target_export`로 판단해야 한다.

### 조회

```sql
SELECT target_table_id, target_table, status, downloadable, object_key, row_count,
       error_code, error_detail
FROM mapping.target_export          -- LH_MAPS_META SQL 분석 엔드포인트
WHERE gold_load_run_id = @goldLoadRunId AND customer_id = @customerId AND batch_id = @batchId
ORDER BY target_table;
```

행이 없으면 내보내기가 아직 시작되지 않았거나 기록 전에 거부된 것이다. 웹 백엔드는 `downloadable = true`인 `object_key`만 제공하고, 고객·배치 권한을 직접 확인해야 한다. 백엔드 코드는 저장소 밖이며 이 조회를 구현·확인하지 않았다.

응답 예시(합성 값. API 형태는 백엔드가 정한다):

```json
{
  "goldLoadRunId": "9c1b1f4e-2f0b-5d3a-8a57-0d6f7c0e1a22",
  "targets": [
    {"targetTableId": "TB_CUSTOMER", "targetTable": "TB_CUSTOMER", "status": "AVAILABLE", "downloadable": true,
     "objectKey": "customers/<customer>/projects/<batch>/exports/9c1b1f4e-2f0b-5d3a-8a57-0d6f7c0e1a22/TB_CUSTOMER.csv",
     "rowCount": 1250, "errorCode": null, "errorDetail": null},
    {"targetTableId": "TB_INBOUND", "targetTable": "TB_INBOUND", "status": "EXPORT_FAILED", "downloadable": false,
     "objectKey": null, "rowCount": null,
     "errorCode": "EXPORT_WRITE_FAILED", "errorDetail": "OSError while exporting TB_INBOUND"},
    {"targetTableId": "TB_MEMO", "targetTable": "TB_MEMO", "status": "NO_ROWS", "downloadable": false,
     "objectKey": null, "rowCount": 0, "errorCode": null, "errorDetail": null}
  ]
}
```

## 6. 저장소 밖 파이프라인에 연결하기

`PL_GOLD_LOAD_test`처럼 저장소에 없는 파이프라인에는 Fabric에서 직접 연결한다.

1. 노트북 활동 `Target_Export` 추가 → 노트북 `Target_Export`.
2. `Gold_Load`의 **성공** 경로에서만 연결, 재시도 0.
3. 1절의 파라미터 4개(모두 String) 입력. `Gold_Load` 활동 이름이 다르면 식의 이름도 바꾼다.
4. `Gold_Load`가 쓰는 `008_gold_load_blk`의 Built-in Resources가 최신이어야 종료 값에 `customer_id`, `batch_id`가 있다. `DEV_FIXTURE` 적재의 종료 값에는 두 값이 없으므로 파라미터를 직접 준다.

## 7. 한계

- 적재 후 릴리스가 철회돼도 내보낼 수 있다. 내보내기용 백엔드 승인 action이 없어 승인을 다시 조회하지 않는다.
- 재실행 때 기존 파일은 크기만 비교한다(내용 해시는 다시 계산하지 않음).
- 파일은 드라이버에서 순차로 쓴다. 대상 행 수가 크면 시간과 드라이버 디스크를 확인해야 한다.
- 여러 실행이 동시에 `target_export`에 `MERGE`하면 Delta 동시성 충돌로 실패할 수 있다. 재실행하면 된다.
- 내보낸 CSV에는 실제 값이 있다. `exports/` 폴더의 접근 권한과 보존 기간은 정하지 않았다(삭제 코드 없음).

## 8. 검증

**로컬** (`tests/test_target_export.py`): 매핑 → Gold 적재 → 내보내기를 실제 Spark 변환으로 실행. 복수 타깃, 승인 컬럼·순서, 타입별 직렬화, 다른 실행·배치·고객 차단, 0건 두 경우, Gold 실패 구분, 일부 실패 후 재시도, 동일 실행 재실행, 쓰기 중 상태.

**Fabric에서 확인할 항목** (`WS_MAPS_DEV`, 합성 데이터):

| # | 입력 | 확인 |
| --- | --- | --- |
| 1 | Git 동기화 | `Target_Export` 노트북·Built-in Resources, `PL_GOLD_LOAD`의 두 번째 활동 |
| 2 | `DEV_FIXTURE` 매핑·적재 후, 같은 패키지 파일을 `Files/pipeline/customers/{c}/projects/{request.batch_id}/mapping_release/{request.mapping_release_id}/{sha}.json`에 업로드하고 `Target_Export`를 `customer_id={c}`, `batch_id`, `gold_load_run_id`로 직접 실행 (`{c}`는 임의의 시험 ID) | 파일명·헤더·값, `target_export` 행, `notebookutils.fs.cp`(`file:///`)와 `mv(create_path=True, overwrite=True)` 동작, 파일 크기 비교 |
| 3 | 2를 같은 값으로 재실행 | 파일이 늘지 않고 다시 쓰지 않음 |
| 4 | CSV 하나를 삭제하고 재실행 | 그 파일만 다시 생성 |
| 5 | `batch_id`나 `customer_id`를 바꿔 실행 | 거부, 새 행·파일 없음 |
| 6 | SQL 승인으로 `PL_GOLD_LOAD` 실행(타깃 2개 이상, 0건 타깃 포함) | `exitValue` 식 해석, `AVAILABLE`/`NO_ROWS`, SQL 분석 엔드포인트 조회 지연 |
| 7 | 한글·개행·따옴표·NULL·빈 문자열·DATE·TIMESTAMP가 든 행 | 4절 규칙 |
| 8 | 실제 규모 데이터 | 실행 시간, 드라이버 메모리·디스크 |
