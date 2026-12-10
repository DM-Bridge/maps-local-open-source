# Silver snapshot, 스키마 해시, DQ 연결, record ID

`docs/mapping-run.md`의 매핑 실행이 의존하는 선행 조건을 정리한다. **0절의 Silver Load 변경은 코드에 구현했지만 테스트와 Fabric 실행으로 검증하지 않았다.** 1~7절은 그 이전에 쓴 제안·분석이며, 0절과 겹치는 부분은 0절이 우선한다. Bronze(record ID, 파일 해시)는 구현하지 않았다. 기준은 `origin/develop` 26c6576이며 정지된 `main`이 아니다.

범례: **[사실]** 코드·문서에서 확인 / **[제안]** 설계 제안 / **[미확인]** 확인하지 못함

## 0. Silver Load 게시 이력 (구현됨, 미검증)

범례: **[구현]** 코드에 있음 / **[미검증]** Fabric·테스트로 확인하지 못함 / **[미구현]** 코드 없음

### 0-1. 변경 파일과 호출 경로

`silver_loader.load_file_to_silver` → `silver_repository.{lookup_registered_schema, upsert_load_history(_ensure_history_columns), find_commit_version, read_at_version}`, 상수는 `silver_config`. 같은 내용을 `fabric/Development_bolyun/006_silver_load_blk.Notebook/Resources/builtin/silver_load/`에 사본으로 맞췄다. 소비 측은 `mapping_run`의 `FabricSilverSnapshotCatalog` → `mapping_gates.check_snapshot_schema_and_dq` → `read_snapshot`.

### 0-2. 이력 grain과 필드

기존 grain 유지: 시도당 1행, 키 `(silver_load_run_id, attempt_no)`, 파일·배치 조회는 `file_id` + `source_batch_id`. 기존 필드는 그대로이고 아래 6개만 추가했다(모두 nullable).

| 필드 | 의미 | 기록 시점 |
| --- | --- | --- |
| `silver_snapshot_id` | 이 시도가 만드는 게시의 논리 ID(uuid4). 시도마다 새로 발급 | `RUNNING` 행을 쓸 때. 고아 게시 식별 근거가 된다 |
| `silver_delta_version` | `silver_table`에서 이 게시를 `VERSION AS OF`로 읽을 정수 버전(BIGINT) | 성공 시에만. 실패 행은 항상 NULL |
| `copy_status` | Candidate→Silver 복사 결과 (0-3) | RUNNING=`PENDING`, 게시 write 반환 후 `COMPLETED`, 반환 전 실패 `FAILED` |
| `candidate_row_count` | 게시 입력(Candidate, file/batch 범위) 행 수 | `RUNNING` 행 |
| `loaded_row_count` | **게시된 그 버전의** Silver(file/batch 범위) 행 수. 이전에도 게시 후 값이었으나 이제 현재 테이블이 아니라 `VERSION AS OF 해당 버전`을 센다. `candidate_row_count`와 같아야 성공 | 성공 시 |
| `schema_id`, `schema_hash` | `schema_id`는 DQ 실행의 값. `schema_hash`는 `file_schema_mapping`이 같은 `schema_id`를 가리킬 때만 그 해시. 아니면 NULL(재계산·추정 없음) | `RUNNING` 행 |

기존 `file_id`, `source_batch_id`, `dq_run_id`, `candidate_table`, `silver_table`은 그대로다.

### 0-3. 상태 의미

- `run_status`: 시도 상태. `RUNNING/SUCCEEDED/FAILED` 의미 유지.
- `copy_status`: 복사가 일어났는지. `PENDING`(진행 중), `COMPLETED`(Silver write가 반환됨; 이후 검증이 실패하면 `run_status=FAILED`와 함께 남아 "Silver 내용이 바뀌었을 수 있음"을 뜻한다), `FAILED`(write 미완료), `NOT_REQUIRED`(복사 안 함).
- `NOT_REQUIRED`: 소비 측(게이트)은 인식하고 `SILVER_COPY_NOT_COMPLETED`로 차단한다. **현재 Silver Load는 이 값을 쓰지 않는다**[미구현 writer]. 복사가 없었던 것은 게시도 DQ 성공도 아니다.
- DQ 상태는 `dq_run_history.run_status/publish_status`에서 별도로 읽는다. 이 이력에 복사하지 않는다.

### 0-4. 매핑 가능 snapshot 조건

모두 만족해야 한다: `run_status='SUCCEEDED'` AND `copy_status='COMPLETED'` AND `silver_snapshot_id`·`silver_delta_version` 존재 AND `schema_id`/`schema_hash`가 요청·레지스트리와 일치 AND `dq_run_id`가 요청과 같고 DQ 실행이 `SUCCEEDED`+`CANDIDATE_PUBLISHED` AND `VERSION AS OF` 읽기 성공 AND 행 수·`__maps_dq_run_id` 일치. 별도 `PUBLISHED` 컬럼은 없고 `SUCCEEDED`를 논리 상태 `PUBLISHED`로 번역만 한다. 이력 컬럼이 없는 테이블은 `SILVER_SNAPSHOT_CONTRACT_UNAVAILABLE`, 값이 NULL인 기존 행은 `SILVER_SNAPSHOT_NOT_REPRODUCIBLE`(보정 없음).

### 0-5. snapshot 생성 시점과 Delta 버전 귀속

1. 게시 대상이 정해지면 `silver_snapshot_id`를 만들고 토큰 `maps-silver-snapshot:{id}`를 만든다. 이력 `RUNNING` 행에 ID를 먼저 기록한다.
2. staging 검증 후 `silver_table` overwrite를 `option("userMetadata", 토큰)`으로 수행한다.
3. `DESCRIBE HISTORY`에서 `userMetadata == 토큰`인 commit이 **정확히 1개**일 때만 그 `version`을 사용한다. 최신 행을 읽지 않으므로 같은 테이블에 대한 동시 write의 버전을 가져오지 않는다.
4. 0개이거나 2개 이상이면 `VersionAttributionError` → 시도 `FAILED`(`failed_stage=VERSION_ATTRIBUTION`, 버전 NULL, `copy_status=COMPLETED`). **snapshot을 발행하지 않는다(fail-closed).**
5. 그 버전을 읽어 행 수를 확인한 뒤에만 `SUCCEEDED`로 확정한다.

**[미검증]** Fabric에서 Delta writer의 `userMetadata` 옵션이 commit에 기록되고 `DESCRIBE HISTORY`의 `userMetadata` 컬럼으로 조회되는지 확인하지 못했다. 동작하지 않으면 모든 게시가 4번으로 실패해 운영 snapshot이 생기지 않는다(안전하지만 진행 불가). 첫 Fabric 실행에서 가장 먼저 확인할 항목이다.

### 0-6. 기존 성공 행과 SKIPPED

`SKIPPED`(이미 적재됨) 판단은 이제 snapshot ID·버전·`copy_status=COMPLETED`를 모두 가진 `SUCCEEDED` 시도가 있을 때만 한다. 기존(레거시) `SUCCEEDED` 행은 snapshot이 없으므로 보정하지 않고 Silver를 같은 내용으로 다시 overwrite해 새 snapshot을 만든다. 운영 배포 시 첫 실행에서 기존 파일의 Silver가 한 번씩 재게시된다는 의미다.

### 0-7. 스키마 변경과 고아 게시

- 기존 `silver_load_history`에 6개 컬럼이 없으면 다음 upsert 때 `ALTER TABLE ... ADD COLUMNS`(nullable 추가만)를 한다. 새 테이블·경로는 만들지 않는다. 이 DDL은 첫 실행 시 기존 테이블에 한 번 일어난다(**[미검증]**).
- 고아 게시(Silver overwrite 후 이력 확정 전 중단): 이력은 `RUNNING`으로 남고 `silver_snapshot_id`가 기록돼 있다. 해당 Silver 테이블 history에 같은 토큰의 commit이 있으면 게시가 실제로 일어난 고아다. 이 행은 `SUCCEEDED`가 아니므로 매핑에서 읽히지 않는다. **자동 복구·탐지 작업은 구현하지 않았다**[미구현]. 같은 batch/file/DQ run의 재시도는 새 snapshot으로 다시 게시한다.
- Delta 로그·파일 보존 설정과 VACUUM 여부는 확인하지 못했다. 과거 snapshot의 재조회가 보장된다고 말할 수 없다.
- 삭제·VACUUM·drop 코드는 추가하지 않았다(기존 staging 정리는 이전과 같다).

### 0-8. DQ와 원본 fallback (AI·웹 소비 계약, 문서만)

이 저장소에는 Fabric 연결 실패 시 원본을 반환하는 fallback 코드가 없었다(해당 동작은 이 저장소 밖에 있을 수 있어 확인하지 못했다). 소비자에게 요구하는 상태 계약:

| 상황 | snapshot 정보 | DQ 상태 | Silver 기반 매핑 |
| --- | --- | --- | --- |
| 이력의 `SUCCEEDED` + `COMPLETED` + ID·버전 존재, 읽기 성공 | 제공 | `dq_run_history`의 `run_status`/`publish_status`를 **별도 값**으로 | 조건 충족 시에만 |
| Fabric 조회 실패 후 원본 반환 | 없음 | `NOT_RUN` 또는 `UNKNOWN` | **차단** |
| `copy_status=NOT_REQUIRED/FAILED/PENDING` | 없음 | DQ 값은 별개이며 성공으로 간주하지 않음 | **차단** |

- 원본 반환·조회 성공을 DQ 성공으로 기록하거나 `dq_completed=true`, `dq_run_id`를 임의로 만들지 않는다.
- AI `readiness.py`는 전달받은 snapshot 정합성만 본다. DQ 통과를 증명하는 것은 이 계약의 DQ 상태 필드이며 AI 쪽 검사가 아니다.
- DQ 경고·격리 행이 있는 `SUCCEEDED`를 업무상 통과로 볼지는 **미합의**(데이터팀 결정)다. 현재는 `run_status=SUCCEEDED`만 수용한다.
- 웹 API/UI와 AI 저장소는 수정하지 않았다.

### 0-9. 소스별 조회 grain, 선택 규칙, 읽기 전용 조회 예시

- 테이블: `LH_MAPS_META__dbo.silver_load_history`(`silver_config.SILVER_LOAD_HISTORY_TABLE`). **시도당 1행**이고 `(silver_load_run_id, attempt_no)`가 키다. `silver_load_run_id`는 `batch + file + dq_run_id`에서 결정적으로 만든 논리 실행이다. 소스·배치 조회 키는 `file_id` + `source_batch_id`.
- Silver 테이블명: 행의 `silver_table`(`LH_MAPS_SILVER__dbo.silver_file_{file_id에서 '-' 제거}`). Silver 데이터 행은 `__maps_meta_file_id`, `__maps_meta_batch_id`, `__maps_dq_run_id`로 파일·배치·DQ 실행에 연결된다.
- **선택 규칙(소비자 계약)**: 소비자는 특정 `silver_snapshot_id`를 지정해 그 행을 읽는다. 매핑 코드(`FabricSilverSnapshotCatalog.get_snapshot`)는 `file_id`, `source_batch_id`, `silver_snapshot_id`로 행을 고르며 "최근 성공" 같은 자동 선택을 하지 않는다. 같은 파일·배치의 최신 시도가 `RUNNING`/`FAILED`이면 "준비되지 않음"으로 답해야 하며 과거 성공 snapshot으로 대체하지 않는다. 이 규칙을 강제하는 조회 API는 **구현하지 않았다**(소비자 쪽 책임).
- DQ 상태는 Silver 행에서 추론하지 않고 `dq_run_id`로 `LH_MAPS_META__dbo.dq_run_history`를 별도 조회한다(`run_status`, `publish_status`). `dq_completed`라는 필드는 이 저장소에 없어서, 그 의미가 실제 DQ 실행·Candidate 게시를 뜻하는지 이 코드로는 확인할 수 없다. 데이터팀 확인 항목이다.

읽기 전용 조회 예시(Spark SQL, 현재 코드의 컬럼명):

```sql
SELECT silver_load_run_id, attempt_no, file_id, source_batch_id, dq_run_id,
       silver_table, run_status, copy_status, silver_snapshot_id, silver_delta_version,
       candidate_row_count, loaded_row_count, schema_id, schema_hash, completed_at
FROM LH_MAPS_META__dbo.silver_load_history
WHERE file_id = :file_id AND source_batch_id = :batch_id AND silver_snapshot_id = :snapshot_id;
-- 매핑 가능: run_status='SUCCEEDED' AND copy_status='COMPLETED' AND silver_delta_version IS NOT NULL
SELECT * FROM <silver_table> VERSION AS OF <silver_delta_version>;
SELECT run_status, publish_status FROM LH_MAPS_META__dbo.dq_run_history WHERE dq_run_id = :dq_run_id;
```

## 1. 현재 상태 요약

| 항목 | 상태 |
| --- | --- |
| `silver_load_history` | **[사실]** `LH_MAPS_META__dbo.silver_load_history`(`silver_config.SILVER_LOAD_HISTORY_TABLE`). 시도당 1행, 키 `(silver_load_run_id, attempt_no)`. 필드: `pipeline_run_id`, `file_id`, `source_batch_id`, `dq_run_id`, `candidate_table`, `silver_table`, `run_status`(RUNNING/SUCCEEDED/FAILED), `started_at`, `completed_at`, `failed_stage`, `error_code`, `loaded_row_count` |
| Silver 게시 방식 | **[사실]** Candidate → staging 테이블 → `silver_file_{file_id}`를 `mode("overwrite")`로 교체 (`silver_loader.py`). 성공 시 이력 확정 |
| snapshot ID / Delta 버전 기록 | **[사실, 변경 전]** 없었음 → 0절에서 구현(미검증) |
| 과거 Silver 재조회 | **[미확인]** 원리상 overwrite마다 Delta 버전이 생기므로 시간 여행이 가능하다. 그러나 어느 버전이 어느 게시인지 기록이 없어 지금은 특정할 수 없고, 이 Lakehouse의 로그·파일 보존 설정(VACUUM, 로그 보존)은 확인하지 못했다. 재현 가능하다고 말할 수 없다 |
| DQ ↔ Silver | **[사실]** DQ(`dq_run_history`)는 Bronze를 검사해 Candidate를 게시한다(`publish_status = CANDIDATE_PUBLISHED`). Silver는 Candidate의 복사본이며 연결은 `silver_load_history.dq_run_id`와 행의 `__maps_dq_run_id` |
| 행 추적 ID | **[사실]** `develop`에 없음. 미병합 브랜치 `origin/feat/bronze-permissive-record-id`에 후보 구현 |

## 2. Silver 게시 이력과 `silver_snapshot_id`

### 2-1. 원칙 (**[제안]**)

- `silver_snapshot_id`는 게시 결과의 **논리 ID**이며 `silver_file_{id}`의 업무 데이터 컬럼이 아니다.
- 게시 시도마다 새 ID를 발급하고 이력 행은 덮어쓰지 않는다. (이미 시도 단위 행이다.)
- **데이터를 실행마다 복사하지 않는다.** 재조회는 Delta 버전으로 한다.
- 이력은 입력의 위치·버전을 찾는 manifest다. 엔진은 이력이 아니라 그 버전의 실제 Silver 데이터를 읽는다(구현됨: `read_snapshot`).
- `silver_version`과 `silver_snapshot_id`를 따로 저장하지 않는다. 논리 ID는 `silver_snapshot_id`, 물리 버전은 `silver_delta_version`으로 구분한다.

### 2-2. 필드 대응

| 제안 필드 | 현재 `silver_load_history` | 조치 |
| --- | --- | --- |
| `silver_snapshot_id` | 없음 | **추가** (STRING). 시도 시작 시 발급, 예: `uuid5(silver_load_run_id, attempt_no)`로 결정적이라 이력 재기록에도 같은 값 |
| `silver_load_run_id` | 있음 | 유지 |
| `file_id` | 있음 | 유지 |
| `batch_id` | `source_batch_id` | 이름만 다름, 유지 |
| `silver_table_name` | `silver_table` | 유지 |
| `silver_delta_version` | 없음 | **추가** (BIGINT). 게시 쓰기 직후 확보 (2-3절) |
| `source_file_sha256` | 없음 | **미결**. 현재 Bronze에도 파일 해시 컬럼이 없다(`__maps_meta_source_file_sha256`은 설계 문서에만 있음). 확보할 수 없으므로 추가하지 않는다 |
| `schema_id`, `schema_hash` | 없음 | **추가**. 게시 시점의 `file_schema_mapping` 값을 기록 (매핑이 나중에 바뀌어도 게시 당시 값을 보존) |
| `dq_run_id` | 있음 | 유지 |
| `row_count` | `loaded_row_count` | 유지 |
| `status` | `run_status` | 별도 컬럼을 만들지 않는다. 읽는 쪽에서 RUNNING→`PUBLISHING`, SUCCEEDED→`PUBLISHED`, FAILED→`FAILED`로 해석 (구현됨). **`PUBLISHED`만 매핑 입력으로 허용** |
| `started_at`, `published_at` | `started_at`, `completed_at` | 성공 행의 `completed_at`을 게시 시각으로 해석 |
| `error_code` | 있음 | 유지 |

기존 SUCCEEDED 행은 `silver_snapshot_id`, `silver_delta_version`이 비어 있다. 어느 Delta 버전이었는지 사후에 알 수 없으므로 소급 채우지 않고, 매핑에 쓰려면 Silver를 다시 게시해야 한다.

### 2-3. 생성·기록 순서 (**[제안]**)

1. 시도를 식별하고 `silver_snapshot_id`를 발급해 `RUNNING`으로 기록한다(스키마 지문·`dq_run_id` 포함).
2. Candidate를 staging에 쓰고 검증한다(현재와 동일).
3. 최종 Silver를 쓴다. 쓰기에 `option("userMetadata", silver_snapshot_id)`를 붙여 Delta 커밋에 snapshot ID를 남긴다.
4. `DESCRIBE HISTORY`에서 `userMetadata = silver_snapshot_id`인 커밋의 `version`을 `silver_delta_version`으로 확보한다. 동시 쓰기가 있어도 **자기 커밋을 정확히 식별**한다. 그 버전을 `VERSION AS OF`로 읽어 행 수를 대조한다.
5. 같은 갱신에서 `silver_delta_version`, `loaded_row_count`, `completed_at`, `run_status = SUCCEEDED`를 확정한다. 이 한 번의 이력 upsert가 `PUBLISHED`가 되는 지점이다.
6. 실패하면 `FAILED`. `FAILED`/`RUNNING` 행은 매핑 입력이 될 수 없다(게이트가 `SILVER_NOT_PUBLISHED`).

**고아 게시:** 3단계 후 5단계 전에 중단되면 Silver는 바뀌었는데 이력은 `RUNNING`이다. 재조정 절차: `RUNNING` 행마다 Delta 히스토리에서 `userMetadata = silver_snapshot_id` 커밋을 찾아, 있으면 행 수 대조 후 5단계를 수행(복구)하고, 없으면 `FAILED`로 닫는다. 이 절차는 Silver Load 노트북의 시작 시 단계 또는 별도 점검으로 둘 수 있다. **[제안, 미구현]**

### 2-4. 재조회 가능성의 선행 조건

- Delta는 overwrite 때 이전 파일을 지우지 않고 로그에 남긴다. 이전 버전은 `VACUUM`과 로그 보존 기간이 지나면 읽을 수 없다. **[미확인]** 이 Lakehouse의 보존·정리(Fabric table maintenance 포함) 설정.
- 재현이 필요한 기간을 업무 소유자가 정하고, 그 기간 이상으로 Delta 보존을 맞춰야 한다. **보존 기간은 임의로 정하지 않았다.**
- 읽을 수 없으면 엔진은 현재 테이블로 대체하지 않고 `SILVER_SNAPSHOT_UNAVAILABLE`로 실패한다.
- 대안: 게시마다 별도 불변 테이블에 복사(저장 비용 증가). 기본안으로 도입하지 않는다.

### 2-5. `snapshot_id` 추가 시 코드 변경 위치 (구현하지 않음)

| 위치 | 변경 |
| --- | --- |
| `src/data_pipeline/silver_load/silver_repository.py` | `_HISTORY_SCHEMA`에 4개 nullable 컬럼 추가. **기존 Delta 테이블 마이그레이션 필요**: `ALTER TABLE ... ADD COLUMNS` (추가만, 파괴적이지 않음). `upsert_load_history`의 merge는 스키마 변경 후에만 동작 |
| `silver_load/silver_loader.py` | `load_file_to_silver`: ID 발급, 게시 쓰기에 `userMetadata`, 버전 조회·검증, 이력 확정, 고아 재조정 |
| `silver_load/silver_config.py` | 필요 시 상수 추가 |
| `fabric/Development_bolyun/006_silver_load_blk.Notebook/Resources/builtin/silver_load/` | 위 모듈의 사본 동기화 (접근이 제한된 폴더, 담당자 협의) |
| `tests/test_silver_load.py`, `tests/test_notebook_builtin_resource_sync.py` | 인메모리 가짜 Spark의 이력 스키마와 동기화 검증 갱신 |

## 3. Source 스키마 식별

**[사실]** `generate_schema_hash`(`schema_hasher.py`): `sha256(JSON([{column_position, column_name, source_data_type(소문자·trim)}], 위치순))`. `nullable`은 명시적으로 제외. 타입 추론 결과는 `file_type_inference`(별도 테이블, 파일·배치·schema_id·컬럼 단위)에 있어 해시에 포함되지 않는다.

- 해시는 **물리 구조(컬럼 위치·이름·원본 타입)** 를 대표한다. CSV는 문자열로 읽으므로 원본 타입은 사실상 모두 `string`이고, 해시는 순서가 있는 컬럼 이름의 지문에 가깝다.
- 매핑 엔진은 이름으로 바인딩하고 변환 규칙(날짜 형식 등)을 계획에 선언하므로 **타입 추론 결과에 의존하지 않는다.** 따라서 `schema_id + schema_hash`로 충분하며 `source_schema_revision`을 필수로 두지 않는다(선택 라벨, 게이트 아님).
- 계획이 나중에 추론 결과를 입력으로 쓰게 되면 해시 계약을 바꾸지 말고 `inference_hash`처럼 별도 지문을 추가한다. **[제안]**
- **[미확인]** `schema_id`가 해시에서 결정적으로 만들어지는지(`schema_repository.py`의 uuid5 네임스페이스 사용으로 보이나 입력 구성은 검토하지 않음). 게이트는 `schema_id`와 `schema_hash`를 모두 비교한다.
- 구현됨(게이트): 요청, snapshot, 레지스트리의 `(schema_id, schema_hash)`가 같아야 하고, Silver의 실제 업무 컬럼(이름·순서)이 레지스트리 컬럼과 같아야 한다(`SOURCE_SCHEMA_MISMATCH`).

## 4. DQ 실행과 Silver snapshot 연결

**관계 (**[제안]**, 구현된 게이트가 이 방향으로 확인):**

```text
Bronze(file_id, batch_id) --DQ 검사--> dq_run_history(dq_run_id, schema_id, rule_set_version, CANDIDATE_PUBLISHED)
                                         \--> Candidate 행(__maps_dq_run_id)
Candidate --Silver Load--> silver_load_history(silver_snapshot_id, dq_run_id, schema_id, schema_hash, silver_delta_version)
                                         \--> Silver 행(__maps_dq_run_id)
```

- snapshot이 `dq_run_id`를 참조한다. `dq_run_history`에 `silver_snapshot_id`를 넣지 않는다. DQ는 snapshot보다 먼저 끝나 이미 확정된 행을 고쳐야 하고, 한 DQ 실행이 여러 번 재게시될 수 있기 때문이다.
- `dq_run_history`는 `schema_hash`가 없고 `schema_id`만 있다. snapshot이 게시 시점의 `schema_hash`를 기록하고 게이트가 `dq.schema_id == snapshot.schema_id`를 확인한다.
- 게이트 확인: snapshot의 `dq_run_id` = 요청의 `dq_run_id`, DQ 실행이 `SUCCEEDED` + `CANDIDATE_PUBLISHED`, 같은 파일·배치, `rule_set_version` = `dq_rule_revision`, 같은 `schema_id`. 입력을 읽은 뒤 `__maps_dq_run_id` 값이 `dq_run_id` 하나뿐인지도 확인한다.
- DQ와 Silver 흐름에서 확인하지 못한 것: 위 4개 snapshot 컬럼이 실제 테이블에 존재하는지(없으면 `SILVER_SNAPSHOT_CONTRACT_UNAVAILABLE`).

## 5. AI 준비 단계와 실행 단계

- AI의 Target 모델·매핑 초안 생성은 `silver_load_history`를 필요로 하지 않는다. Source 스키마 레지스트리(`schema_id`, `schema_hash`, 컬럼)와 프로파일링 근거를 쓴다. 엔진·게이트 코드는 이 단계에 관여하지 않는다.
- 매핑 **실행** 시에만 파이프라인이 `silver_load_history`에서 요청한 `file_id`·`batch_id`·`silver_snapshot_id`의 `PUBLISHED` 행을 확인하고, 그 `silver_delta_version`을 읽어 행 수·DQ 실행 ID·스키마를 대조한다.

## 6. 행 추적 ID `__maps_meta_record_id`

### 6-0. A안 구현 현황 (`feat/bronze_load-record-id`)

- **구현함**: `ID = UUIDv5(고정 네임스페이스, f"{file_id}:{record_ordinal}")`(문자열). `record_ordinal`은 헤더 제외 논리 레코드 순번(1부터, 따옴표 안 줄바꿈은 한 레코드). 구현과 규칙은 `docs/bronze-load.md`의 "행 ID와 CSV 읽기"에 있다. Bronze 두 사본(`Data_Pipeline_Validation/001_bronze_load`, `Development_bolyun/00_bronze_load Copy_blk`)을 같은 내용으로 맞췄다. `Baseline/00_bronze_load ver3`(이전 기준)와 미병합 `feat/bronze-permissive-record-id`는 건드리지 않았다.
- 순번은 아래 6-1의 미병합 브랜치와 달리 `monotonically_increasing_id()`를 쓰지 않고 `zipWithIndex()`로 파싱 시점에 확정한다. 그 브랜치의 PERMISSIVE 읽기는 가져오지 않았다(현재 `develop`의 `FAILFAST` 정책 유지).
- **전달 경로(코드·로컬 Spark로 확인)**: Bronze → (Schema/타입 추론/프로파일링/Canonical은 `__maps_meta_` 접두사 컬럼을 업무 컬럼에서 제외하므로 영향 없음) → DQ `prepare_candidate_rows`가 Bronze 컬럼을 그대로 이어받아 Candidate에 포함 → Silver Load가 Candidate를 그대로 복사 → 매핑이 `__maps_meta_record_id`를 읽음(`bind_source_columns`). `tests/test_bronze_record_id.py`가 로컬 Spark에서 Bronze 단계와 DQ Candidate, 매핑 바인딩까지 확인한다. Silver 쓰기는 로컬에 Delta가 없어 실행하지 못했다.
- **재처리**: 기존 Bronze/Silver 데이터에는 ID가 없고 소급 부여하지 않는다(일괄 수정 없음). 아래 "ID가 없는 기존 데이터"를 따른다.
- **[전제·미확인]** 같은 업로드를 재처리할 때 웹 백엔드가 SQL에 저장된 같은 `file_id`를 다시 전달한다. 이 저장소에서는 백엔드 동작을 확인할 수 없고, PR #58의 `files` 매개변수 계약만 따른다.

#### ID가 없는 기존 Bronze/Silver 데이터를 매핑하려면

| 상태 | 필요한 재처리 |
| --- | --- |
| Bronze 테이블에 `__maps_meta_record_id` 컬럼이 없음 | **Bronze 적재(001)부터** 같은 Landing 배치·같은 `file_id`로 다시 실행. Bronze는 파일별 테이블을 overwrite하므로 컬럼이 새로 생긴다 |
| Bronze에는 있으나 Candidate에 없음 | **DQ(technical_dq)부터** 새 `dq_run_id`로 재실행 |
| Candidate에는 있으나 Silver에 없음 | **Silver Load**만 재실행(이미 성공한 시도라도 manifest가 없으면 다시 게시) |
| Silver에 ID가 있음 | 재처리 불필요 |

Bronze를 다시 적재해도 같은 `file_id`와 같은 CSV면 행 ID는 같다. `file_id`가 달라지면 ID도 달라진다. 이전 `dq_run_id`/`silver_snapshot_id`로 만든 이전 매핑 결과는 이전 ID를 참조하며, 재적재한 뒤 새 snapshot으로 다시 매핑해야 한다.

### 6-1. 요구와 현재 후보

- 용도: 행 단위 Quarantine, 원본 추적, 재처리, Gold lineage. **업무 PK가 아니며 매핑 키·중복 판정 키로 쓰지 않는다.** 엔진은 이를 불투명 문자열로만 전달한다(PK 중복은 Target PK 값으로만 판단).
- 재시도 시 같은 원본 행에 같은 ID가 유지되어야 한다. Spark 재분배 후 안정성이 보장되지 않는 임의 행 번호에는 기대지 않는다.
- **[사실]** 현재 Bronze(`Data_Pipeline_Validation/001_bronze_load`)는 파일별 테이블을 매 실행 `overwrite`한다. ID 컬럼이 없다.
- **[사실]** 미병합 `origin/feat/bronze-permissive-record-id`: `{file_id}:{ordinal}`. ordinal은 `row_number() over (order by monotonically_increasing_id())`이며 "multiLine 파일은 한 파티션으로 읽힌다"는 가정에 의존한다(코드 주석). 같은 파일 바이트이고 단일 파티션 읽기가 유지되는 동안에만 재현된다. **이 가정은 Spark가 보장하는 계약이 아니므로 확정하지 않는다.**

### 6-2. 선택지 (**[제안]**, 결정 필요)

| 안 | 방식 | 재시도 안정성 | 위험 |
| --- | --- | --- | --- |
| A | 파일 내 논리 레코드 순번 (미병합 브랜치) | 파일 바이트·읽기 순서가 같으면 같음 | 읽기 순서·파티션 가정, 전체 정렬로 단일 파티션 집중 |
| B | 첫 적재 시 랜덤 UUID를 저장하고 재시도는 기존 값 재사용 | 같은 파일(체크섬 동일)이면 재사용 | Bronze가 overwrite라 기존 값을 먼저 읽는 로직과 파일 체크섬이 필요(현재 없음). 테이블 삭제 후 복구 불가 |
| C | `sha256(비밀 키, file_id, 행 내용, 동일 내용 행 내 순번)` | 정렬·재분배와 무관. 동일 내용 행은 서로 구별할 필요가 없어 순번 배정이 순서에 의존하지 않음 | 행 내용이 바뀌면 ID가 바뀜. 키 없는 해시는 개인정보 추측에 노출되므로 키 관리가 필요 |

권고: 순서 가정을 없애려면 C를 우선 검토하되 키 관리를 플랫폼이 정해야 한다. A를 쓰려면 단일 파티션 읽기와 파일 순서 재현을 실제 Fabric에서 검증해야 한다. **구현 전 결정 사항이며 어느 쪽도 구현하지 않았다.**

### 6-3. 변경 위치와 영향 (A안 구현 전 분석. 현황은 6-0)

| 위치 | 영향 |
| --- | --- |
| `fabric/Data_Pipeline_Validation/001_bronze_load.Notebook/Resources/builtin/bronze_load/ingest.py` (`_add_lineage_columns`, `ingest_batch_csvs`) 및 개발 사본 | ID 컬럼 추가. Bronze는 `overwriteSchema=true`로 쓰므로 컬럼 추가는 다음 적재에서 반영 |
| Schema Management / 타입 추론 / 프로파일링 | `__maps_meta_` 접두사 컬럼을 업무 스키마에서 제외하는지 확인 필요 (`common/config.py`의 `SYSTEM_COLUMN_PREFIX`는 있으나 각 모듈의 제외 동작은 검토하지 않음) **[미확인]** |
| 기술 DQ | `prepare_candidate_rows`가 Bronze 컬럼을 그대로 이어받는 것으로 보이며(`__maps_dq_` 예약어만 검사), 실행 확인은 하지 못함 **[미확인]** |
| Silver Load | Candidate를 복사하므로 컬럼이 있으면 그대로 전달 |
| 마이그레이션 | 기존 Bronze/Silver 테이블에는 ID가 없다. 소급 부여할 수 없고 Landing 파일에서 재적재가 필요. 재적재는 파일 해시·`batch_id` 재사용 정책(Bronze 재시도 규칙)과 함께 정해야 한다 |
| 매핑 엔진 | ID가 없으면 `SOURCE_RECORD_ID_MISSING`으로 실행 전 중단 (구현됨) |

## 7. 구현 가능한 부분과 보류 항목

| 구분 | 내용 |
| --- | --- |
| **구현함** | `silver_snapshot_id` 요청 계약, snapshot manifest 읽기(`FabricSilverSnapshotCatalog`), Delta 버전 읽기, `schema_id + schema_hash` 게이트와 컬럼 대조, DQ·snapshot 연결 검증, `MappingExecutionPipeline`/`TransformationEngine` 분리, transform·validation 별도 카운트 |
| **선행 조건 (미구현)** | Silver Load의 snapshot 이력 기록, Delta 보존 기간 결정, 고아 게시 재조정, `record_id` 방식 결정과 Bronze 변경, 파일 체크섬 |
| **미확인** | Fabric에서의 `VERSION AS OF`·`userMetadata` 동작, 이 Lakehouse의 VACUUM/로그 보존, `schema_id` 생성 규칙, 각 모듈의 `__maps_meta_` 컬럼 처리 |
