# 매핑 이후 실행 (Transformation Engine)

승인된 Target 모델·매핑 릴리스를 정확한 Silver 버전에 적용해 Candidate와 Quarantine에 저장하는 공통 엔진과 Fabric 실행 노트북이다. Candidate를 Gold에 적재하는 별도 실행과 웹 호출 계약은 [gold-load.md](gold-load.md)에 있다. 이 문서는 구현 범위, 계약, 미결 사항을 기록한다.

- **상태:** 구현됨, **Fabric에서 실행하지 않았다.** 로컬 단위 테스트의 범위는 11절.
- **설계 기준:** `MAPS_매핑이후_파이프라인_아키텍처_설계서_초안.md`, `MAPS_저장소_아키텍처_2026-11-19`, `MAPS_매핑_바인딩_실행이력_설계서_초안.md`
- **범위 밖:** AI 모델 생성, 웹 UI, SQL DB 스키마·마이그레이션, 클라우드 경로·권한·배포

## 1. 위치

| 구분 | 경로 |
| --- | --- |
| 소스 (Git 기준) | `src/data_pipeline/mapping_run/` |
| 노트북 | `fabric/Development_bolyun/007_mapping_run_blk.Notebook/` (Built-in Resources는 소스의 사본) |
| 파이프라인 | `fabric/Development_bolyun/PL_MAPPING.DataPipeline/`, `PL_MAPPING_DEV_FIXTURE.DataPipeline/` (7절) |

노트북은 `Development_bolyun`에 둔다(요청에 따라 이 폴더만 사용). 이 폴더는 다른 담당자의 영역이므로 병합 전에 담당자와 협의한다. `008_gold_load_blk`와 `PL_GOLD_LOAD`도 같은 폴더에 있고 같은 패키지 사본을 가진다.

## 2. 설계·기존 코드와의 차이 (구현 전 확인 결과)

| # | 설계 가정 | `develop`의 실제 | 이 구현의 처리 |
| --- | --- | --- | --- |
| 1 | 불변·재조회 가능한 Silver 입력 식별자 | Silver는 `silver_file_{id}`를 **overwrite**. `silver_load_history`에 snapshot ID·Delta 버전이 없음 | 요청 필드를 `silver_snapshot_id`로 확정(논리 ID). 엔진은 이력(manifest)이 가리키는 `silver_delta_version`으로 Delta 시간 여행(`VERSION AS OF`)해 읽는다. **버전이 기록돼 있지 않으면 `SILVER_SNAPSHOT_NOT_REPRODUCIBLE`로 거부, 이력 컬럼이 없으면 `SILVER_SNAPSHOT_CONTRACT_UNAVAILABLE`.** Silver Load 변경(이력 컬럼·`copy_status`·`userMetadata` 기반 버전 귀속)은 구현했고 `docs/silver-snapshot-and-record-id.md` 0절에 있다. 테스트·Fabric 실행은 하지 않았다 |
| 2 | Source 스키마 식별 | `schema_id` + `schema_hash`가 있음. 해시는 컬럼 위치·이름·소문자 원본 타입의 sha256이며 nullable·타입 추론은 제외(`schema_hasher.py` 확인) | `source_schema_id` + `source_schema_sha256`(=`schema_hash`)만 게이트로 사용. `source_schema_revision`은 **선택·기록 전용**. 게이트가 레지스트리·snapshot·Silver 실제 컬럼(이름·순서)을 대조 |
| 3 | DQ ↔ Silver 연결 | DQ는 Bronze를 검사해 **Candidate**를 게시하고(`dq_run_history`), Silver는 Candidate의 복사본. 연결은 `silver_load_history.dq_run_id`와 행의 `__maps_dq_run_id` | snapshot이 `dq_run_id`를 참조하는 방향으로 검증(`dq_run_history`에는 snapshot ID를 넣지 않음, 근거는 별도 문서). `schema_id`, 규칙 개정, `CANDIDATE_PUBLISHED`, 행의 `__maps_dq_run_id`를 확인 |
| 4 | 행 추적 `record_id` | 현재 Bronze/Silver에 `__maps_meta_record_id` 없음 (`docs/technical-dq.md`) | 컬럼이 없으면 `SOURCE_RECORD_ID_MISSING`으로 실행 전 중단. 생성·대체하지 않음 |
| 5 | 합성 멱등성 키 (`file+batch+sha+...`) | 요청 계약은 호출자가 주는 `idempotency_key`, `source_file_sha256` 없음 | 호출자 키를 그대로 사용. 같은 키에 다른 요청 내용이면 `IDEMPOTENCY_KEY_CONFLICT` |
| 6 | 승인 권한 원천은 SQL | SQL 스키마·연계 미확정 | `AuthorizationProvider` 인터페이스만 구현, 기본은 fail-closed |
| 7 | META/Gold 테이블명 | 미확정 (설계서도 "사전 가정 금지") | `mapping_config.py`의 **잠정 상수**. 확정 시 한 곳만 수정 |
| 8 | Release package 위치 | 미확정 | 경로를 코드에 두지 않음. 승인 응답의 `package_uri`로만 읽음 |
| 9 | 기존 `Baseline/03_mapping_run` | 가변 `maps_review` 테이블, Gold **후보 Delta 저장**, SQL 승인 없음, 도메인 고정 연산(`code_lookup`, `fk_lookup`) | 이전 설계의 구현이라 교체·수정하지 않았고, 새 패키지는 독립이다. 기존 연산 중 `copy`는 `identity`, `format_date`/`format_timestamp`는 `parse_date`/`parse_timestamp`에 대응하며 나머지는 미지원으로 거부 |

## 2-1. 책임 구분

| 구성 | 책임 | 코드 |
| --- | --- | --- |
| `MappingExecutionPipeline` | 요청 검증, 멱등성·`mapping_run_id`·`attempt_no`, 승인·Silver snapshot·스키마·DQ 게이트, 패키지 로드·해시, snapshot 읽기, 이력·단계 이벤트, 최종 상태 | `mapping_pipeline.py`, `mapping_gates.py`, `mapping_catalog.py` |
| `TransformationEngine` | Source 바인딩, 계획 검증, 허용 transform, 다중 Target 관계·키, Target validation, 통과/격리 분기, Candidate·Quarantine 저장 | `mapping_engine.py`, `mapping_plan.py`, `mapping_registry.py` |
| `GoldLoadPipeline` | 지정한 매핑 실행의 Candidate를 승인 확인 후 Gold에 적재, lineage·적재 이력 | `gold_load.py` |

Transform 실패(`TYPE_CONVERSION_FAILED` 등, stage `TRANSFORM`)와 validation 실패(`REQUIRED_VALUE_MISSING`, `FK_UNRESOLVED` 등, stage `TARGET_VALIDATE`)는 오류 코드, 단계 이벤트, Target별 건수(`conversion_failed_count`, `validation_failed_count`)를 따로 남긴다.

## 3. 실행 입력 계약

필드는 아래와 같고(`source_schema_revision`만 선택), 누락·추가·빈 문자열·앞뒤 공백은 `REQUEST_INVALID`로 거부한다. 개발 예시는 합성 값만 쓴다.

```json
{
  "file_id": "in-001", "batch_id": "batch-001",
  "silver_snapshot_id": "silver-snapshot-7",
  "source_schema_id": "schema-001", "source_schema_sha256": "example-hash",
  "dq_run_id": "dq-001", "dq_rule_revision": "dq-r4",
  "mapping_release_id": "release-001", "mapping_revision": "mapping-r2",
  "target_model_id": "target-model-001", "target_model_revision": "target-r3",
  "idempotency_key": "stable-logical-request-key"
}
```

`mapping_run_id`는 `idempotency_key`와 `attempt_no`에서 결정적으로 만든다. 같은 키가 이미 완료됐으면 재실행하지 않고 기존 결과를 `ALREADY_COMPLETED`로 반환한다. 실패 재시도는 `attempt_no`를 올린다.

## 4. SQL 연계 계약 (인터페이스만, SQL 팀 제공 사항)

구현체가 없으면 `UnconfiguredAuthorizationProvider`가 모든 요청을 `AUTHORIZATION_UNAVAILABLE`로 거부한다. 이 저장소는 SQL 테이블·컬럼을 가정하지 않는다. 타입 정의는 `mapping_contracts.py`의 `ReleaseAuthorization`이다.

`get_release_authorization(request) -> ReleaseAuthorization` 가 돌려줘야 하는 값:

| 필드 | 의미 |
| --- | --- |
| `authorization_ref` | 권한 결정의 불투명 식별자·개정(CAS 등). 데이터 쓰기 직전 재조회해 바뀌면 중단 |
| `mapping_release_id`, `mapping_revision`, `target_model_id`, `target_model_revision` | 응답이 대상으로 하는 참조. 요청과 다르면 `AUTHORIZATION_REFERENCE_MISMATCH` |
| `mapping_status`, `target_model_status` | `APPROVED` 만 통과. `REVOKED`는 별도 코드 |
| `release_status` | `ACTIVE` 만 통과 |
| `execution_permitted` | 호출자의 프로젝트/파일/배치 실행 권한 |
| `scope_file_id`, `scope_batch_id`, `source_schema_id/sha256` | 승인된 Source 범위 |
| `required_target_set_applicable`, `required_target_set_confirmed` | 필수 Target 전체 집합 확인이 필요한 범위인지, 확인됐는지 |
| `package_uri`, `package_sha256` | 불변 릴리스 패키지와 해시 (패키지 파일 UTF-8 텍스트의 sha256) |

조회 불가·미확인 상태는 예외로 알려야 한다. 엔진은 어떤 예외도 승인으로 해석하지 않는다.

### DEV_FIXTURE

`authorization_mode = "DEV_FIXTURE"`를 명시해야만 고정된 가짜 승인 응답을 쓴다.

- `environment`가 `dev` 또는 `local`이어야 하고, `MAPS_ENVIRONMENT`가 설정돼 있으면 개발 환경이어야 한다. 변수가 없다고 승인되지는 않는다(명시 인자가 여전히 필요).
- `fixture_package_uri`, `fixture_package_sha256`을 직접 줘야 한다.
- `mapping_run.execution_mode`와 모든 단계 이벤트에 `DEV_FIXTURE`가 남고, 노트북 로그에 경고가 출력된다.
- 기본값(빈 값)·`SQL`·알 수 없는 값은 승인으로 이어지지 않는다.
- 한계: 코드는 노트북이 운영 워크스페이스에서 실행되는지를 확인할 수 없다. 개발 Lakehouse인지의 방어는 `environment` 인자와 운영 배포 통제에 의존한다.

## 5. 처리 순서와 구현 위치

| 단계 | 내용 | 코드 | 이벤트 stage |
| --- | --- | --- | --- |
| 1 | 요청 검증, 멱등성, `mapping_run_id`/`attempt_no` | `ExecutionRequest`, `MappingExecutionPipeline` | `INTAKE` |
| 2 | 승인·철회·릴리스 | `mapping_gates.check_authorization` | `GATE` |
| 3 | Silver snapshot·Source 스키마 | `check_snapshot_schema_and_dq` | `GATE` |
| 4 | 해당 snapshot에 연결된 DQ 성공 | `check_snapshot_schema_and_dq` | `GATE` |
| 5 | 패키지 로드, 해시·참조 확인 | `load_package`, `check_package_references` | `LOAD_RELEASE` |
| 6 | Source 바인딩 (전부 또는 전무) | `TransformationEngine.prepare` → `bind_source_columns` | `BIND` |
| 7 | Target·관계·필수 매핑·연산 사전 검증(릴리스 계약 기준, Gold 테이블 불필요) | `validate_plan`, `preflight_candidate` | `PLAN_VALIDATE` |
| 8 | 의존성 그래프, 부모→자식 순서, 순환 거부 | `topological_order` | `PLAN_VALIDATE` |
| 9~10 | 변환·검증 (한 Spark 실행의 논리 단계) | `TransformationEngine` | `TRANSFORM`, `TARGET_VALIDATE` |
| 11 | 통과 행(`WARNED` 포함) Candidate 저장, 차단 행 Quarantine | `_write_candidate`, `_write_quarantine` | `CANDIDATE_WRITE`, `QUARANTINE_WRITE` |
| 12 | Candidate·Quarantine 건수 대사, 요약 | `reconcile` | `RECONCILE` |

2~8단계 실패는 데이터 쓰기 전에 중단하고 `mapping_run`을 `FAILED`로 남긴다. 행 단위 실패는 해당 행만 격리한다.

Target마다 하나의 DataFrame에 변환·검증을 컬럼으로 구성하고 executor 메모리/디스크에 캐시한 뒤, 통과 행은 Candidate Delta 테이블에, 차단 행은 Quarantine에 저장한다. 매핑 실행은 Gold를 쓰지 않는다.

## 6. 릴리스 패키지 (엔진 측 계약 `plan_schema_version` 1.0)

AI·백엔드 계약은 아직 확정되지 않았다. 엔진이 읽는 구조만 정의한다. 아래 필드를 맞추지 못하면 실행 전 오류 코드로 거부된다.

```json
{
  "package_type": "mapping_release_package",
  "plan_schema_version": "1.0",
  "mapping_release_id": "release-001", "mapping_revision": "mapping-r2",
  "engine": {"min_engine_version": "0.1.0", "transform_registry_version": "0.1.0"},
  "target_model": {
    "target_model_id": "target-model-001", "revision": "target-r3",
    "tables": [
      {"name": "customer",
       "key_policy": {"strategy": "FROM_SOURCE", "on_duplicate_in_batch": "QUARANTINE_ALL"},
       "columns": [
         {"name": "customer_id", "type": "STRING", "nullable": false, "key_role": "PK"},
         {"name": "customer_name", "type": "STRING", "nullable": true}]},
      {"name": "interaction",
       "key_policy": {"strategy": "FROM_SOURCE", "on_duplicate_in_batch": "QUARANTINE_ALL"},
       "columns": [
         {"name": "interaction_id", "type": "STRING", "nullable": false, "key_role": "PK"},
         {"name": "customer_id", "type": "STRING", "nullable": false, "key_role": "FK"},
         {"name": "event_at", "type": "TIMESTAMP", "nullable": false}]}
    ],
    "relationships": [
      {"from": "interaction.customer_id", "to": "customer.customer_id", "cardinality": "many-to-one"}
    ]
  },
  "mapping_plan": {
    "source_schema_ref": {"schema_id": "schema-001", "sha256": "example-hash"},
    "source_to_target": [
      {"source_column": "고객번호", "target_table": "customer", "target_column": "customer_id",
       "transform": {"op": "string_trim", "args": {}}},
      {"source_column": "고객번호", "target_table": "interaction", "target_column": "customer_id",
       "transform": {"op": "string_trim", "args": {}}},
      {"source_column": "접수번호", "target_table": "interaction", "target_column": "interaction_id",
       "transform": {"op": "string_trim", "args": {}}},
      {"source_column": "접수일", "target_table": "interaction", "target_column": "event_at",
       "transform": {"op": "parse_timestamp", "args": {"format": "yyyyMMdd"}}}
    ],
    "relationships": [
      {"target_fk": "interaction.customer_id", "references": "customer.customer_id",
       "resolution": {"op": "resolve_target_key", "source_key": "고객번호"}}
    ],
    "type_inference_ref": {"type_profile_sha256": "example-profile-hash", "type_inference_run_id": null},
    "load_order": ["customer", "interaction"],
    "validations": [{"target": "customer.customer_id", "rule": "not_null"}],
    "unmapped_required_targets": []
  }
}
```

해석 규칙:

- **타입:** `STRING, INT, LONG, DOUBLE, BOOLEAN, DATE, TIMESTAMP`. 연산 결과 타입이 Target 타입과 다르면 `TRANSFORM_TYPE_MISMATCH` (명시적 `cast`/`parse_*` 필요).
- **키 정책:** 모든 Target 테이블에 PK와 `key_policy`가 필요하다. 구현된 것은 `FROM_SOURCE`(키를 Source 컬럼에서 변환), `GENERATE_ID`(아래 생성 키)와 `on_duplicate_in_batch = QUARANTINE_ALL`(같은 키가 배치에 2행 이상이면 모두 격리, 생존 행을 고르지 않음)뿐이다. 선언이 없으면 `KEY_POLICY_UNDEFINED`, 기존 키 검색·병합 등 다른 값은 `KEY_POLICY_UNSUPPORTED`로 실행 전 거부한다. 키를 추측하지 않는다.
- **생성 키 (`GENERATE_ID`):** 단일 PK만. 매핑 행은 `{"target_table", "target_column", "transform": {"op": "generate_key", "args": {"key_id": "<customerId>/<table>.<column>", "prefix"?: "..."}}}`이며 `source_column`이 없다. 엔진이 Silver `__maps_meta_record_id`에 내부 바인딩한다. 규칙·키 정책·PK·`prefix`가 어긋나면 `KEY_POLICY_UNSUPPORTED`, 정책이 `GENERATE_ID`인데 규칙이 없으면 `REQUIRED_TARGET_UNMAPPED`.
  - 값: `prefix + upper(sha256("maps-key-1|" + key_id + "|" + record_id))`의 앞 `20 - len(prefix)`자리(항상 20자). 실행 ID, `idempotency_key`, 릴리스·스냅샷 ID는 넣지 않으므로 **같은 Silver 스냅샷과 승인 매핑이면 재실행해도 행마다 같은 키**다.
  - 범위: `record_id`는 `file_id` + 파일 안 레코드 순번이다. 다른 스냅샷의 같은 `record_id`도 같은 키를 받지만 내용이 다른 행일 수 있어, Gold 적재가 lineage로 막는다([gold-load.md](gold-load.md) 4절). 업로드가 바뀌면(새 `file_id`) 키도 새로 생긴다. 업무 개체 식별자가 아니다.
  - 입력 검사: 생성 키를 쓰는 릴리스는 Candidate 쓰기 전에 범위 안 모든 행의 `record_id`가 비어 있지 않고 유일한지 확인한다. 아니면 `SOURCE_RECORD_ID_INVALID`로 실행을 멈춘다. 배치 안 생성 키 중복은 `PK_DUPLICATE_IN_BATCH`로 격리된다.
- **관계:** 부모는 단일 컬럼 PK여야 한다. 해석 방식은 `resolve_target_key`만 지원하며, 자식 FK 컬럼은 `source_to_target`으로 Source 컬럼에서 매핑돼 있어야 하고 `source_key`가 있으면 그 컬럼과 같아야 한다. FK 존재 검사는 **이번 실행의 부모 Candidate와 기존 부모 Gold 테이블(있으면)**을 대상으로 하므로 이전에 적재된 부모 키도 인정된다. 관계 선언이 있으면 `foreign_key_exists`는 항상 적용된다. 자기 참조와 순환은 `RELATIONSHIP_CYCLE`.
- **필수 컬럼:** `nullable=false`, PK, `is_required=true` 인 Target 컬럼은 반드시 매핑돼야 한다(`REQUIRED_TARGET_UNMAPPED`). 계획의 `unmapped_required_targets`가 비어 있지 않아도 같은 코드로 거부한다.
- **Target 테이블:** 컬럼·타입은 릴리스 계약이 정한다. 매핑 실행에는 Gold 테이블이 필요 없다. 기존 Candidate 테이블의 타입이 다르면 `CANDIDATE_TABLE_SCHEMA_MISMATCH`, Target 컬럼 이름이 Candidate 기술 컬럼과 겹치면 `CANDIDATE_COLUMN_RESERVED`. Gold 생성·검사는 [Gold 적재](gold-load.md)가 한다.

## 7. 실행 파이프라인 (`PL_MAPPING`, `PL_MAPPING_DEV_FIXTURE`)

웹·백엔드가 승인된 매핑 실행 요청을 넘기면 `007_mapping_run_blk` 노트북 하나를 호출한다. 요청 검증, 승인·패키지·Silver/DQ 게이트, 변환·검증, Candidate/Quarantine 저장, 이력 기록은 모두 기존 `MappingExecutionPipeline`과 `TransformationEngine`이 하며 파이프라인은 별도 처리 경로를 갖지 않는다. 두 파이프라인 모두 Fabric에 동기화하거나 실행한 적이 없다(정적 구조 테스트만 있다).

| 항목 | `PL_MAPPING` (웹·백엔드 호출용) | `PL_MAPPING_DEV_FIXTURE` (개발 전용) |
| --- | --- | --- |
| 활동 | `TridentNotebook` `Mapping_Run` → `007_mapping_run_blk` (notebookId `e3e73b35-3d23-4155-bbc1-05f102d0430f`) | 동일 |
| 호출자가 줄 수 있는 파라미터 | `request_json`만 (3절 JSON 문자열, 기본 빈 값) | `request_json`, `environment`(기본 `dev`), `fixture_package_uri`, `fixture_package_sha256`(기본 빈 값) |
| 승인 방식 | `authorization_mode`를 **`SQL`로 고정**. 호출자가 바꿀 수 없다. SQL 승인 Provider가 연결되기 전에는 `AUTHORIZATION_UNAVAILABLE`로 거부된다(fail-closed) | `DEV_FIXTURE`로 고정. 합성 패키지 URI·해시를 주지 않으면 거부된다 |
| 노트북에 전달 | `pipeline_run_id = @pipeline().RunId`, `request_json`, 나머지 승인 파라미터는 상수 | 동일 + `environment`, `fixture_*`는 파이프라인 파라미터 |
| 재시도·제한 | 자동 재시도 0, 타임아웃 12시간(시작값, 실제 처리 시간으로 조정 필요) | 동일 |

호출 계약(웹·백엔드 → 파이프라인):
- 요청 본문은 3절의 `ExecutionRequest` 필드만 쓴다. 알 수 없는 필드(`approved` 등)와 누락·빈 값은 `REQUEST_INVALID`로 거부되며 이때는 **`mapping_run`에 행이 만들어지지 않는다**.
- 승인은 요청 값으로 판단하지 않는다. 승인·철회·릴리스 상태, 패키지 URI·해시는 `AuthorizationProvider`(SQL, 미구현)가 돌려주고, Silver snapshot과 DQ는 Fabric 이력(`silver_load_history`, `dq_run_history`)으로 확인한다.
- 파이프라인 실행 ID는 호출자가 Fabric 작업 실행 응답에서 얻는다. 호출 방식(작업 스케줄러 API 등)과 인증은 이 저장소에서 확인하지 못했고 백엔드와 합의해야 한다.

결과 계약(파이프라인 → 웹·백엔드):

| 상황 | 파이프라인 | 호출자가 읽는 값 |
| --- | --- | --- |
| 완료 | 성공. 노트북 종료 값이 JSON: `status`(`CANDIDATE_READY`/`CANDIDATE_READY_WITH_QUARANTINE`), `mapping_run_id`, `attempt_no`, `execution_mode`, `silver_snapshot_id`, `silver_delta_version`, `input_count`, `candidate_write_count`, `quarantine_count`, `targets[]`(Target별 건수). **Gold는 아직 적재되지 않았다** | 종료 값 |
| 이미 완료된 같은 요청 | 성공. 종료 값 `status=ALREADY_COMPLETED`, 기존 `mapping_run_id`, `result_status`, 건수. 새 실행·저장 없음 | 종료 값 |
| 실행 중 실패(승인, 게이트, 계획, 쓰기, 대사) | **실패**. 예외가 그대로 올라가 활동이 실패한다 | `mapping_run`에서 `pipeline_run_id`로 조회: `mapping_run_id`, `status=FAILED`, `failure_stage`, `error_code`, `error_detail`(값 없는 고정 문구) |
| 접수 전 거부(`REQUEST_INVALID`, `IDEMPOTENCY_KEY_CONFLICT`) | **실패**. 기록이 만들어지기 전이다 | `mapping_run` 행 없음. 파이프라인 오류 메시지의 오류 코드만 있다 |
| 타임아웃·취소·노트북 비정상 종료 | **실패**(성공으로 처리하지 않음). 이력의 마지막 단계에서 `RUNNING`으로 남을 수 있다 | `mapping_run`이 `RUNNING`이면 종료 상태가 기록되지 않은 중단이다. 호출자는 이를 성공으로 보면 안 된다 |

호출자는 `REJECTED`(접수 전 거부 = 파이프라인 실패이면서 `mapping_run` 행이 없음)와 `FAILED`(행이 있고 `status=FAILED`)를 이렇게 구분할 수 있다. 값(고객 데이터)은 파이프라인 로그와 오류 메시지에 들어가지 않는다: 오류 상세는 코드별 고정 문구와 식별자뿐이다. Quarantine에는 원본 행이 저장되므로 접근 권한을 따로 제한해야 한다.

재시도와 중복:
- 파이프라인은 자동 재시도하지 않는다. 재시도는 호출자가 같은 `idempotency_key`와 같은 본문으로 다시 보내는 것이다. 이미 완료됐으면 `ALREADY_COMPLETED`, 실패했으면 `attempt_no`가 1 늘어난 새 `mapping_run_id`로 다시 실행한다. 같은 키에 다른 내용을 보내면 `IDEMPOTENCY_KEY_CONFLICT`다.
- Candidate·Quarantine은 insert-only이며 `mapping_run_id`로 구분한다. 일부 Target만 저장한 뒤 실패하면 `FAILED`로 남고 그 실행은 Gold 적재 대상이 아니다.
- **동시 실행은 막지 않는다.** 같은 `file_id`·`batch_id`를 병렬로 실행해도 엔진과 파이프라인은 거부하지 않는다(`RUNNING` 시도는 완료로 보지 않으므로 새 시도가 시작된다). 호출자(백엔드)가 같은 범위를 직렬화해야 한다. 이 위험은 해결되지 않았다.

## 8. Transform / validation registry (`TRANSFORM_REGISTRY_VERSION` 0.1.0)

JSON의 Python/SQL을 `eval`하거나 동적 실행하지 않는다. 계획의 인자는 타입 검사 후 Spark 리터럴로만 전달된다.

| 구분 | 구현됨 | 미지원(명시적 거부) |
| --- | --- | --- |
| transform | `identity`, `string_trim`, `string_upper`, `string_lower`, `cast`(→ STRING/INT/LONG/DOUBLE/BOOLEAN), `parse_date`, `parse_timestamp`, `value_map`, `parse_boolean` | `concat`, `split`, `substring`, `regex_replace`, `normalize_phone`, `mask`, `hash`, `constant`, `code_lookup`, `generate_key`, `lookup_existing_key`, `merge_duplicates`, 기존 Baseline 명칭(`copy`, `format_date`, `format_timestamp`, `fk_lookup`) — `UNSUPPORTED_TRANSFORM`. 그 외 알 수 없는 ID도 같은 코드 |
| validation | `not_null`, `allowed_values`, `max_length`, `range`(숫자), `foreign_key_exists`(관계 기반), PK 배치 내 중복(암묵) | `regex_match`, `unique`, `cross_field`, `custom` — `UNSUPPORTED_VALIDATION` |
| 실패 처리 | `QUARANTINE_ROW`(기본), `WARN`(기록만, 행 진행) | `REJECT_ROW` — `DISPOSITION_UNSUPPORTED` |

변환 의미(문서화된 가정):

- 변환 입력은 Silver 문자열이다. `cast`/`parse_*`는 공백뿐인 값을 NULL로 보고 변환 오류로 세지 않는다(그 뒤 필수 검사가 판단). 공백이 아닌 값이 NULL로 변환되면 `TYPE_CONVERSION_FAILED`/`DATE_PARSE_FAILED`/`TIMESTAMP_PARSE_FAILED`.
- `value_map`에 없는 값은 `VALUE_MAP_UNMAPPED`. 기본값을 만들지 않는다.
- `parse_boolean`은 `args.mapping`(공백 없는 문자열 키 → JSON `true`/`false`)에 선언된 값만 변환한다. 비교는 trim 후 대소문자 구분 정확 일치이며 Spark `cast`의 `y`/`yes`/`1` 같은 관대한 해석을 쓰지 않는다. 빈 값은 NULL, 표에 없는 값은 `VALUE_MAP_UNMAPPED`(행 quarantine)이고 기본값을 만들지 않는다. 출력 타입은 BOOLEAN이라 BOOLEAN 대상 컬럼에만 쓸 수 있다. 레지스트리 버전(`0.1.0`)은 올리지 않았다: 올리면 기존 패키지의 `transform_registry_version` 검사가 깨진다.
- 엔진은 실행 동안만 `spark.sql.ansi.enabled=false`, `spark.sql.legacy.timeParserPolicy=CORRECTED`로 두고 끝나면 원복한다(NULL-on-failure 의미에 필요). 날짜 패턴은 허용 문자만 가능하다.

## 9. 오류 코드

`mapping_errors.py`가 코드 정의, 범주 집합(`GATE_ERRORS`, `PLAN_ERRORS`, `ROW_ERRORS`, `WRITE_ERRORS`)과 예외(`GateError`, `PlanError`, `WriteError`)를 가진다.

- **실행 게이트:** `REQUEST_INVALID`, `AUTHORIZATION_UNAVAILABLE`, `DEV_FIXTURE_NOT_PERMITTED`, `EXECUTION_NOT_PERMITTED`, `AUTHORIZATION_REFERENCE_MISMATCH`, `MAPPING_NOT_APPROVED`, `MAPPING_REVOKED`, `TARGET_MODEL_NOT_APPROVED`, `TARGET_MODEL_REVOKED`, `RELEASE_NOT_ACTIVE`, `REQUIRED_TARGET_SET_UNCONFIRMED`, `SOURCE_SCOPE_MISMATCH`, `SILVER_NOT_PUBLISHED`, `SILVER_SNAPSHOT_MISMATCH`, `SILVER_SNAPSHOT_CONTRACT_UNAVAILABLE`, `SILVER_SNAPSHOT_NOT_REPRODUCIBLE`, `SILVER_COPY_NOT_COMPLETED`, `SILVER_SNAPSHOT_UNAVAILABLE`, `TYPE_INFERENCE_UNAVAILABLE`, `TYPE_INFERENCE_CHANGED`, `SOURCE_SCHEMA_MISMATCH`, `DQ_NOT_SUCCESS`, `DQ_CANDIDATE_NOT_PUBLISHED`, `DQ_VERSION_MISMATCH`, `RELEASE_PACKAGE_UNREADABLE`, `RELEASE_PACKAGE_DIGEST_MISMATCH`, `RELEASE_REFERENCE_MISMATCH`, `IDEMPOTENCY_KEY_CONFLICT`
- **계획:** `PLAN_SCHEMA_UNSUPPORTED`, `TYPE_INFERENCE_REF_MISSING`, `ENGINE_VERSION_INCOMPATIBLE`, `REGISTRY_VERSION_MISMATCH`, `PLAN_MALFORMED`, `SOURCE_COLUMN_NOT_FOUND`, `SOURCE_COLUMN_AMBIGUOUS`, `SOURCE_RECORD_ID_MISSING`, `TARGET_TABLE_NOT_FOUND`, `TARGET_COLUMN_NOT_FOUND`, `TARGET_COLUMN_DUPLICATED`, `REQUIRED_TARGET_UNMAPPED`, `UNSUPPORTED_TRANSFORM`, `UNSUPPORTED_VALIDATION`, `TRANSFORM_ARGS_INVALID`, `TRANSFORM_TYPE_MISMATCH`, `DISPOSITION_UNSUPPORTED`, `RELATIONSHIP_REFERENCE_INVALID`, `RELATIONSHIP_RESOLUTION_UNSUPPORTED`, `RELATIONSHIP_CYCLE`, `KEY_POLICY_UNDEFINED`, `KEY_POLICY_UNSUPPORTED`, `LOAD_ORDER_INVALID`, `CANDIDATE_TABLE_SCHEMA_MISMATCH`, `CANDIDATE_COLUMN_RESERVED`, `GOLD_TABLE_SCHEMA_MISMATCH`(FK 부모 Gold)
- **행:** `TYPE_CONVERSION_FAILED`, `DATE_PARSE_FAILED`, `TIMESTAMP_PARSE_FAILED`, `VALUE_MAP_UNMAPPED`, `REQUIRED_VALUE_MISSING`, `VALUE_NOT_ALLOWED`, `VALUE_TOO_LONG`, `VALUE_OUT_OF_RANGE`, `PK_DUPLICATE_IN_BATCH`, `FK_UNRESOLVED`
- **Gold 적재:** `MAPPING_RUN_NOT_FOUND`, `MAPPING_RUN_REQUEST_MISMATCH`, `MAPPING_RUN_NOT_LOADABLE`, `CANDIDATE_MISMATCH`, `GOLD_TABLE_SCHEMA_MISMATCH`, `GOLD_TABLE_KEY_VIOLATION`, `GOLD_ROLLBACK_PENDING`, `GOLD_CONCURRENT_COMMIT`, `ROLLBACK_BLOCKED`, `ROLLBACK_FAILED`
- **쓰기·복구:** `CANDIDATE_WRITE_FAILED`, `GOLD_WRITE_FAILED`, `QUARANTINE_WRITE_FAILED`, `LINEAGE_WRITE_FAILED`, `RECONCILIATION_FAILED`, `HISTORY_WRITE_FAILED`, `AUTHORIZATION_CHANGED_DURING_RUN`, `UNEXPECTED_ERROR`

계획 오류는 발견된 문제를 모두 `diagnostics`(코드 + 값 없는 설명)로 한 번에 기록하고 첫 문제의 코드를 요약 `error_code`로 쓴다.

## 10. 저장·이력 (모든 테이블명은 잠정)

| 대상 | 테이블 | 내용 |
| --- | --- | --- |
| META Delta | `LH_MAPS_META__mapping.mapping_run` | 시도당 1행: 입력 버전, 릴리스·Target 개정본, 패키지 해시, `authorization_ref`, `execution_mode`, 엔진·registry 버전, 상태, `input/gold_write/quarantine` 건수, `failure_stage`, `error_code`, 읽은 Silver Delta 버전, Target별 건수(`details_json`) |
| META Delta | `LH_MAPS_META__mapping.mapping_run_stage_event` | 단계 시작/성공/실패 (append). Target별 이벤트의 대상은 `details_json.target_table` |
| META Delta | `LH_MAPS_META__mapping.mapping_row_issue` | `source_record_id`, 규칙·오류 코드, 고정 문구의 비민감 설명, 처리 결과. **값 없음** |
| Gold Delta | `LH_MAPS_GOLD__candidate.mapping_{target}` | 통과 행(`WARNED` 포함)의 Target 값·PK·원본 레코드 ID. insert-only |
| Gold Delta | `LH_MAPS_GOLD__dbo.{target}` | **Gold 적재 실행**이 쓴다. PK 기준 `MERGE` |
| META Delta | `LH_MAPS_META__mapping.gold_load_run` | **Gold 적재** 시도당 1행 |
| Gold Delta | `LH_MAPS_GOLD__quarantine.mapping_quarantine` | 실패 행의 Source 원본 행(JSON)과 오류 코드. **원본 값이 들어가므로 접근 제한 필요** |
| Gold Delta | `LH_MAPS_GOLD__dbo.gold_record_lineage` | **Gold 적재 실행**이 쓴다. 설계 10.4 + `idempotency_key`, `silver_snapshot_id` |

- Candidate·Quarantine·lineage·행 오류 메타는 **append 전용**이며 `mapping_run_id`로 구분한다. 재시도는 새 `mapping_run_id`와 증가한 `attempt_no`(`idempotency_key` + `attempt_no`에서 결정적으로 생성)를 쓰므로 이전 시도의 행은 남는다(삭제·덮어쓰기 없음). Gold 적재는 `CANDIDATE_READY*`인 실행만 읽는다.
- **같은 `mapping_run_id`의 단계 재호출:** 단순 append는 중복 행을 만든다. 그래서 이 테이블들은 `insert_missing`(MERGE의 `WHEN NOT MATCHED INSERT`만 사용, update·delete 없음)로 쓴다. 키: Candidate·Quarantine·lineage `(mapping_run_id, target_table, source_record_id)`, 행 오류 `(mapping_run_id, target_table, source_record_id, rule_id)`. 같은 run id로 다시 호출하면 이미 있는 키는 넣지 않고 부분 기록 뒤 재호출도 빠진 행만 채운다. **한계:** Delta에는 unique 제약이 없다. 같은 run id의 동시 실행은 Delta의 낙관적 동시성 충돌에만 의존하고, 새 테이블 최초 생성은 일반 append다. MERGE는 같은 run id의 기존 행을 읽는 비용이 있다. 단계 이벤트(`mapping_run_stage_event`)는 로그이므로 이 보호 대상이 아니며 재호출 시 이벤트가 늘 수 있다. 이 동작은 실행해 보지 않았다.
- 상태: `CANDIDATE_READY`(격리 0), `CANDIDATE_READY_WITH_QUARANTINE`, `FAILED`. `SUCCEEDED`/`COMPLETED_WITH_QUARANTINE`는 이전 엔진(매핑 안에서 Gold 적재)의 기록이다. 대사는 Target마다 `Candidate + Quarantine = 입력`이며 Candidate·quarantine 테이블을 다시 읽어 건수를 확인한다. `gold_write_count`는 NULL이고 Candidate 합계는 `details_json.candidate_write_count`다.

## 10-1. 확정 결정별 반영 현황

| 결정 | 코드 반영 | 문서·선행 조건 |
| --- | --- | --- |
| Silver snapshot | **구현**: `silver_snapshot_id` 요청, `PUBLISHED`만 허용, 기록된 `silver_delta_version`을 `VERSION AS OF`로 읽음, 없거나 못 읽으면 중단(최신으로 대체 안 함) | Silver Load 이력 확장은 **구현했으나 미검증**(`docs/silver-snapshot-and-record-id.md` 0절; `copy_status=COMPLETED`도 필수). 보존 설정 **미확인**이라 재현 가능성을 주장하지 않음 |
| DQ 연결 | **구현**: DQ `SUCCEEDED`, Candidate `CANDIDATE_PUBLISHED`, Silver `PUBLISHED`, 읽기 가능 여부를 **각각 별도 검사**. snapshot→`dq_run_id`, 같은 파일·배치·`schema_id`·규칙 개정, 행의 `__maps_dq_run_id` | 아래 10-2. 판정 의미는 데이터팀 미확정. DQ 조회 API/UI는 범위 밖 |
| 스키마 | **구현**: `schema_id`+`schema_hash` 게이트와 컬럼 대조. `source_schema_revision`은 선택 기록 | 해시는 nullable·타입 추론 미포함(확장 가정 안 함) |
| 타입 추론 근거 | **구현(미실행)**: 계획의 `type_profile_sha256`(필수)을 현재 프로파일 지문과 비교(기본 `CURRENT_MATCH`) 또는 기록만(`PROVENANCE_ONLY`). `type_inference_run_id`는 **선택·미검증** | 아래 10-3. **AI가 본 당시 프로파일의 재현이 아님** |
| 행 추적 ID | **구현**: ID 컬럼이 없으면 `SOURCE_RECORD_ID_MISSING`으로 실행 전 중단. ID를 생성하지 않음 | 아래 10-4 |
| 원본 파일 해시 | 코드 없음. 이 해시에 의존하는 주장도 하지 않음 | 아래 10-5 |
| 보존 | 삭제·VACUUM·만료 코드 **없음**. Quarantine·lineage·행 오류는 insert-only(재호출 중복 방지 포함) | 아래 10-6 |
| 이름·책임 | **구현**: `MappingExecutionPipeline` / `TransformationEngine`, transform·validation 별도 코드·단계·건수 | 2-1절 |
| 부분 커밋 | Gold 적재는 실패 시 롤백(보상 방식). 매핑 저장은 해결하지 않음 | 아래 10-7 |

## 10-2. DQ 상태와 Silver snapshot의 연결 (Fabric 게이트, API/UI 아님)

DQ 입력(Bronze) → Candidate → Silver snapshot의 관계는 `dq_run_id`가 잇는다. 게이트는 아래 **네 가지를 서로 다른 사실로 따로** 확인한다. 어느 하나도 다른 것의 대용이 아니다.

| # | 확인 | 근거(현재 존재하는 것) | 실패 코드 |
| --- | --- | --- | --- |
| 1 | 이 파일·배치의 DQ 실행이 성공했다 | `dq_run_history.run_status == SUCCEEDED`, 같은 `file_id`/`source_batch_id`, `rule_set_version` = `dq_rule_revision`, `schema_id` = snapshot의 `schema_id` | `DQ_NOT_SUCCESS`, `DQ_VERSION_MISMATCH` |
| 2 | 그 실행의 Candidate 게시가 완료됐다 | `dq_run_history.publish_status == CANDIDATE_PUBLISHED` | `DQ_CANDIDATE_NOT_PUBLISHED` |
| 3 | 그 `dq_run_id`를 참조하는 Silver 게시가 성공했다 | snapshot의 `dq_run_id` = 요청의 `dq_run_id`, snapshot이 `PUBLISHED`(`silver_load_history.run_status == SUCCEEDED`에서 읽음) | `SILVER_NOT_PUBLISHED`, `DQ_VERSION_MISMATCH` |
| 4 | snapshot이 `silver_delta_version`으로 실제 읽힌다 | 읽기 시 `VERSION AS OF`, 행 수 = `loaded_row_count`, 행의 `__maps_dq_run_id`가 `dq_run_id` 하나 | `SILVER_SNAPSHOT_NOT_REPRODUCIBLE`, `SILVER_SNAPSHOT_UNAVAILABLE`, `SILVER_SNAPSHOT_MISMATCH`, `DQ_VERSION_MISMATCH` |

- 이력 없음, 테이블 없음, 값 불명은 모두 통과가 아니라 중단이다(미확인은 통과로 보지 않는다).
- `silver_load_history`의 snapshot 컬럼은 Silver Load가 기록하도록 구현했지만 Fabric에서 실행·확인하지 않았다(기존 테이블에는 첫 실행 때 추가됨). 컬럼이 없으면 `SILVER_SNAPSHOT_CONTRACT_UNAVAILABLE`, 기존 행은 `SILVER_SNAPSHOT_NOT_REPRODUCIBLE`, `copy_status`가 `COMPLETED`가 아니면 `SILVER_COPY_NOT_COMPLETED`.
- **데이터팀 계약 미확정:** (a) 경고·격리 행이 있는 `SUCCEEDED`를 허용 가능한 성공으로 볼지, (b) 업무 DQ·사람 검토 승인이 필요한지, (c) 같은 DQ 실행의 재게시를 허용할지. 현재는 `run_status == SUCCEEDED`만 수용하며 이는 보수적 해석일 뿐 합의된 업무 규칙이 아니다.
- 현재 제약: `dq_run_history`에는 Silver 버전 연결이 없고 연결은 snapshot 쪽에서만 만든다(`docs/silver-snapshot-and-record-id.md` 4절).

## 10-3. 타입 추론 근거 (계약과 한계)

**확인된 사실:** `file_type_inference`는 `(batch_id, file_id, column_position)` 기준 MERGE로 **제자리 갱신**된다. 실행 ID가 생성·저장·검증되지 않는다. 읽을 수 있는 것은 "현재 저장된" 프로파일뿐이며 AI가 읽은 시점의 불변 스냅샷은 없다.

**계약 (`mapping_plan.type_inference_ref`):**

| 필드 | 상태 | 의미 |
| --- | --- | --- |
| `type_profile_sha256` | **필수** | AI 쪽이 읽은 프로파일에서 계산한 지문. 없으면 `TYPE_INFERENCE_REF_MISSING` |
| `type_inference_run_id` | **선택, 미구현 계약** | 실제 producer가 ID를 발급하기 전에는 비워 둔다. 있으면 감사용으로 기록만 하고 **검증하지 않는다** |
| (향후) 불변 프로파일 참조 | **미구현** | 프로파일을 불변 객체(예: META Files JSON)로 보관하고 URI+sha256을 가리키는 필드. 아직 없으며 코드도 읽지 않는다 |

**지문 정의** (`compute_type_profile_sha256`, `schema_hash`와 분리):

- 컬럼마다 객체 `{column_position(정수), column_name, inferred_data_type, inference_status}` 하나, `column_position` 오름차순.
- JSON 직렬화: 키 정렬, 공백 없는 구분자, `ensure_ascii=False`, UTF-8 → sha256 hex.
- 제외: 샘플 수·비율·시드, 추론 방법·사유, 시각, `source_data_type`(이미 `schema_hash`에 있음). 같은 결론으로 재실행하면 같은 값.
- AI팀이 `type_profile_sha256`을 제공하고 이 계산식에 맞추기로 했다. 입력은 `file_schema` JSON `columns[]`에서 위 네 필드만 뽑은 값이다. 양쪽이 같은 값을 내는지는 고정 벡터(`tests/test_type_profile_fingerprint.py`)로 확인한다. 상태 값은 `SUCCESS`/`NO_DATA`/`UNKNOWN`/`ERROR`이고 `inferred_data_type`은 NULL이 아니며(Fabric `file_type_inference` 컬럼이 NOT NULL), 컬럼 순번은 1부터다. AI 쪽 계산이 다르면 항상 불일치한다.

**게이트 동작 (파이프라인 `type_profile_gate`):**

| 모드 | 동작 | 용도 |
| --- | --- | --- |
| `CURRENT_MATCH` (기본) | 현재 프로파일 지문 ≠ 계획의 지문이면 `TYPE_INFERENCE_CHANGED`, 현재 프로파일이 없으면 `TYPE_INFERENCE_UNAVAILABLE`로 **중단**(fail-closed) | 현재 값이 계획의 지문과 같을 때만 진행 |
| `PROVENANCE_ONLY` | 중단하지 않고 계획의 지문과 비교 결과를 `mapping_run.type_profile_check`에 `..._NOT_ENFORCED`로 기록 | 불변 참조가 생기기 전 감사용 |

- 어느 모드에서도 **최신 프로파일로 조용히 대체하지 않는다.** 비교값은 항상 계획이 가진 지문이다.
- **한계:** 이 비교는 "현재 프로파일이 계획의 지문과 같다"만 말한다. AI가 그 프로파일을 읽었음을 증명하지 않고, 당시 프로파일을 복원하지도 못한다. 승인 후 바뀌었다가 되돌아온 경우는 알 수 없다. 즉 **AI 입력의 재현이 아니다.** 엄격한 동일성 검증은 불변 프로파일 참조와 실제 `type_inference_run_id`가 생긴 뒤에만 가능하며, 이것이 선행 조건이다.
- 재검토 규칙: 불일치면 AI 계획을 재검토하고 새 승인 릴리스를 받은 뒤 실행한다.
- 기록: `mapping_run`에 `type_profile_sha256`(계획 값), `type_inference_run_id`(있을 때), `type_profile_check`(MATCH / MISMATCH / UNAVAILABLE, 미강제 시 `_NOT_ENFORCED` 접미).

## 10-4. 행 추적 ID와 업무 키

- `__maps_meta_record_id`는 Quarantine·오류·lineage·재처리용 **기술 ID**다. Target 업무 키(고객번호 등)와 분리한다. 업무 키는 Target PK로 선언되어 upsert와 배치 내 중복 판정에만 쓰고, 기술 ID는 그 판정에 쓰지 않는다. 엔진은 기술 ID를 불투명 문자열로만 옮긴다.
- 엔진 처리: Silver에 ID 컬럼이 없으면 **임의 ID를 Spark에서 만들지 않고** 바인딩 단계에서 `SOURCE_RECORD_ID_MISSING`으로 중단한다. 행 단위 Quarantine과 lineage가 필수인 이 엔진에는 "ID 없이 진행하는" 모드가 없다(미지원).
- 자연키 해시는 모든 도메인·파일에 키가 있다는 가정이 필요하므로 채택하지 않는다.
- **결정 필요(Bronze 담당):** Bronze 재실행에서 ID를 유지하는 방법이 미결이다. 현재 Bronze는 파일 테이블을 매번 `overwrite`한다. 미병합 `{file_id}:{ordinal}`은 읽기 순서 안정성이 보장되지 않아 안정된 구현으로 보지 않는다. 선택지·영향은 `docs/silver-snapshot-and-record-id.md` 6절. 이번 Mapping 범위에서 생성 방식을 정하지 않았다.

## 10-5. 원본 파일 해시 (제안, 미구현)

- 확인된 사실: `source_file_sha256`은 저장되지 않는다. `file_id`는 `batch_id + 파일명` 기반(`uuid5`)이라 같은 이름의 내용이 바뀌어도 같을 수 있다.
- 제안: 원본 수신 또는 Bronze manifest(파일 단위 1행)에 내용 SHA-256을 기록한다. Bronze/Silver 모든 행에 중복 컬럼으로 넣지 않는다. 파일 단위 메타데이터이므로 `file_id`+`batch_id`와 함께 조회한다.
- 현재 상태에서 이 엔진은 `silver_snapshot_id`로 입력을 구분하며, **파일 내용 동일성이나 Bronze 재시도 동일성을 증명한다고 주장하지 않는다.** 멱등성 키에도 이 해시는 들어 있지 않다(호출자 키 사용).
- 생성·저장은 Bronze/수신 담당 범위이며 이번에 구현하지 않았다.

## 10-6. 보존과 수명주기

- 기본 전제는 원본, Bronze, Silver snapshot, Gold, Quarantine, 실행 이력을 **삭제하지 않는 것**이다. 이 코드는 삭제, `VACUUM`, `OPTIMIZE`, 만료, 정리를 하지 않으며 새 `DELETE`/덮어쓰기도 없다. (Gold Target의 PK `MERGE`는 업무 upsert이고, 이력·Quarantine·lineage는 append 전용이다.)
- **미확인:** 실제 Delta 로그·파일 보존 설정과 Fabric table maintenance 설정. 확인 전에는 "전부 보존 구현 완료"라고 할 수 없다. 설정 검증 항목으로 남긴다.
- 확장 지점(제안): 향후 회원 요청 후 3개월 삭제, 마이그레이션 완료 후 삭제를 지원하려면 모든 산출물이 추적 키를 갖고 있어야 한다. 이미 `mapping_run_id`, `idempotency_key`, `file_id`, `batch_id`, `silver_snapshot_id`가 Quarantine·lineage·이력에 있어 삭제 범위를 이 키들로 지정할 수 있다. 삭제 트리거, 데이터 범위, 실행 주체, 법적 보존 충돌, Delta 물리 삭제 방식은 **확정되지 않았고 구현하지 않았다.**

## 10-7. 부분 커밋과 재시도

- 매핑 실행은 Target마다 Candidate → Quarantine을 커밋하며 Target 간 원자성이 없다(완료 상태가 아니면 적재 대상이 아니다). Gold 적재는 실패 시 모든 Target을 이전 Delta 버전으로 되돌리고 lineage 단일 커밋으로 확정한다. 트랜잭션이 아닌 보상 방식이며 범위와 한계는 [gold-load.md](gold-load.md) 4절.
- Gold 적재 재시도 규칙은 [gold-load.md](gold-load.md) 4절. 실패한 매핑 시도가 남긴 Candidate·Quarantine 행은 남는다.
- 같은 `mapping_run_id`의 단계 재호출은 10절의 `insert_missing`으로 중복을 막지만 위 한계(unique 제약 없음, 미실행)가 있다.
- 결정이 필요한 것: 롤백할 수 없는 부분 반영(`ROLLBACK_REQUIRED`)의 감시·조치 주체, 같은 키가 다른 파일에서 올 때의 소유권, `RUNNING`에 멈춘 시도의 동시 실행 방지(SQL 임대).

## 11. 검증 현황

**두 단계 분리 이후:** `tests/test_mapping_gold_split.py`가 로컬 Spark에서 실제 변환·검증·FK와 매핑→Gold 적재 제어 흐름을 실행한다. Delta 저장은 메모리 대체물이다. 아래 목록은 분리 전 기록이다.

**실행한 검증 (로컬, Spark 클러스터 없음):**

- `tests/test_mapping_run.py` 53개 통과 (Python 3.14, 로컬 pyspark 4.3.0 import만 사용, `delta`는 stub): 요청 계약, 승인 provider의 fail-closed와 `DEV_FIXTURE` 가드, 승인 게이트의 코드별 거부, snapshot·스키마·DQ 게이트(DQ 성공/Candidate 게시/Silver 게시/Delta 버전이 각각 별도 실패), 패키지 해시·참조, 타입 지문 필수 규칙, 바인딩(모호·누락·예약 컬럼·record ID 없음), 계획 검증(필수 미매핑, 미지원 연산, 키 정책, 관계 해석, 순환, load order, 가짜 코드 연산 거부), registry, 오류 코드 목록, 타입 지문 계산.
- `tests/test_notebook_builtin_resource_sync.py` 8개 통과 (`mapping_run` 사본 동기화 항목 추가).
- `tests/test_mapping_pipeline_definition.py` 10개 통과: 두 파이프라인이 `007` 노트북을 logicalId로 호출하는지, 노트북 파라미터와 정확히 일치하는지, 운영용이 `SQL`로 고정되고 승인 입력을 노출하지 않는지, 자동 재시도 0·타임아웃 설정, 비밀 값 없음, 노트북이 실패를 삼키지 않고 요약을 종료 값으로 반환하는지(정적 검사).
- `tests/test_mapping_run_flow.py` 15개 통과: 가짜 이력으로 `MappingExecutionPipeline.run`의 제어 흐름을 검증한다. 잘못된 요청은 기록 전에 거부, 승인은 요청 값으로 판단하지 않음, 같은 키 재전송은 `ALREADY_COMPLETED`, 다른 내용은 `IDEMPOTENCY_KEY_CONFLICT`, 실패 후 재시도는 `attempt_no` 증가, 승인 Provider 미구현은 `GATE` 단계 실패, Gold 쓰기 실패는 `FAILED`로 기록하고 예외를 다시 던짐(성공으로 응답하지 않음), 예기치 않은 오류 메시지가 이력에 새지 않음, 이력 쓰기 실패가 원래 오류를 가리지 않음, Spark 설정 복원.
- `py_compile` 통과.

**검증하지 않은 것 (Spark/Fabric이 필요하거나 이 테스트의 범위 밖):**

- 변환·validation·FK·PK 중복의 실제 Spark 동작, `F.filter/exists/transform` 람다, Gold `MERGE`, `insert_missing`(MERGE insert-only)의 재호출 중복 방지, `VERSION AS OF` 시간 여행, `to_timestamp`/`ANSI` 설정 원복, `spark.read.text(wholetext)` 패키지 읽기.
- 이력 테이블(`mapping_run`, 단계 이벤트)의 실제 쓰기, 부분 Gold 쓰기 후 재시도의 실제 결과, `run`의 정상 완료 경로(가짜 이력으로는 게이트 이후를 실행하지 않았다).
- 두 파이프라인의 Fabric 동기화와 실행, 노트북 활동의 `exitValue` 형식, 타임아웃·취소 시 실제 이력 상태.
- Silver Load·DQ·Bronze의 실제 이력 컬럼과의 호환(선행 조건이 구현되지 않음).
- DEV_FIXTURE의 운영 방어는 코드 가드만 테스트했고 워크스페이스 분리는 확인하지 못했다.
- 기존 테스트 전체(`tests/` 나머지)는 이번에 실행하지 않았다. 동기화 테스트만 실행.

## 12. 미결 계약 (팀 간 합의 필요)

| 우선 | 항목 | 담당 후보 |
| --- | --- | --- |
| P0 | `AuthorizationProvider` 실제 구현(SQL 스키마, 승인·철회·릴리스 상태 조회, CAS 개정) | 백엔드/SQL |
| P0 | Silver Load 이력 기록(구현됨)의 Fabric 검증: `userMetadata` 귀속, 이력 `ALTER`; Delta 로그·파일 보존 기간을 재현 기간 이상으로 정함 | Silver/Fabric/플랫폼 |
| P1 | `source_schema_revision`은 선택 라벨. 필요 시 레지스트리 노출 여부 결정 | 스키마 관리 |
| P0 | Bronze/Silver에 `__maps_meta_record_id` 도입 | Bronze/DQ |
| P0 | 릴리스 패키지 JSON 계약(6절)과 META Files 위치·발행 주체 | AI/백엔드/플랫폼 |
| P0 | 다중 Target 키 정책(신규 발급, 기존 키 검색, 중복 병합) | 업무 소유자 |
| P1 | META·Gold 테이블명과 네임스페이스, 보존 기간, Quarantine 접근 권한 | META/플랫폼 |
| P1 | Gold 키 소유권: 같은 키가 다른 파일·배치에서 오면 `MERGE`가 갱신(마지막 쓰기 우선) | 업무 소유자 |
| P1 | 동시 실행 임대: `RUNNING`에 멈춘 시도와 동시 실행을 Fabric만으로 구분할 수 없다 | 백엔드/SQL |
| P1 | Gold 롤백 전제의 Fabric 검증(`userMetadata`·`RESTORE`), 같은 Gold 테이블 작업의 직렬화, `ROLLBACK_REQUIRED` 감시 | Fabric/백엔드 |
| P1 | `REJECT_ROW` 의미(격리와의 차이)와 `WARN` 처리 정책 | 업무 소유자 |
| P1 | 실행 이력 테이블 파티션, `mapping_row_issue` 증가량 관리 | META/플랫폼 |
| P0 | 타입 추론의 불변 근거: 실제 `type_inference_run_id` 발급, 프로파일의 불변 보관과 참조, `type_profile_sha256` 정의 합의(현재 `file_type_inference`는 제자리 갱신·ID 없음) | 타입 추론/AI |
| P0 | DQ 성공의 업무 의미(경고·격리 행 허용 여부, 업무 DQ 승인 필요 여부) | 데이터팀 |
| P1 | 원본 파일 SHA-256 기록 위치(수신 또는 Bronze manifest) | 수신/Bronze |
| P1 | Delta 보존 설정 검증과 수명주기(삭제 트리거·범위·실행 주체) | 플랫폼/업무 소유자 |
| P1 | 웹팀 DQ 상태 조회 요청은 이번 범위 밖. 필요 시 10-2의 판정 규칙을 입력으로 별도 협의 | 웹/Fabric |
## Multi-source JOIN releases

Plan schema `1.0` uses the original single-file contract. Plan schema `1.1` still takes the base file's existing pipeline request. The approved package digest also covers `source_join`, which contains the reviewed `maps.source-join.v1` relation and one Silver and type-profile pin per selected file. Preparation verifies the target-model document, mapping document and receipt under their existing OneLake folders. Each document carries `executionAllowed: false`. The application SQL authorization remains authoritative.

The JOIN uses a single base file and one ordered edge per reference. An edge specifies the exact schema name and ordinal for both columns, LEFT or INNER, and N:1 or 1:1. Keys have equal supported Spark types and compare without coercion. NULL keys do not match. Duplicate non-NULL reference keys, or duplicate base keys on a 1:1 edge, fail before candidate writes. The run records counts for NULL keys, duplicates, matches, misses and output rows by edge in META. The mapping plan binds each file and 1-based column ordinal to `source_<file GUID without hyphens>_<ordinal>` and uses the existing transform registry and target validation.

Gold continues to consume the candidate by `mapping_run_id`. A separate backend SQL claim authorizes the exact Gold dispatch and candidate run. Install the JOIN-capable Fabric notebooks and apply the web API database migration before publishing the web backend. Keep the web multi-source capability disabled until the Fabric definitions and the existing execution identity are verified in DEV.
