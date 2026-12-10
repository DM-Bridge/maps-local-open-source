# Stage 12 column delivery intake

The read-only `mapping_run.column_mapping_delivery.inspect_delivery` adapter consumes the immutable combined Target model, separate column mapping and receipt from the existing META Files prefix. Resolve an exact `DeliveryScope` from trusted application state; its `object_keys()` returns receipt, mapping and Target keys in that order. Read those exact bytes under the configured prefix and pass them to the adapter. Do not discover a release by scanning the latest folder.

The adapter verifies receipt byte digests, scope, schema identity, version, both Target fingerprints, mapping revision, reviewed link coverage, composite column identities and redundant names. It projects explicit supported operations (`identity`, `parse_date`, `parse_timestamp`, `parse_boolean`, `cast`) into the engine's `source_to_target` row shape, using the existing registry for argument and output type checks. `parse_boolean` carries its explicit value table in `args.valueMap` (string keys without surrounding whitespace, JSON boolean values); `valueMap` is rejected for every other operation, and a plain `identity` into a BOOLEAN target stays a `TRANSFORM_TYPE_MISMATCH` blocker. `cast` takes no producer arguments (every `args` field is null): the conversion type is the Target column's own engine type, and only `INT`/`INTEGER`, `LONG`/`BIGINT` and `DOUBLE` targets are accepted (blank becomes NULL, non-numeric values are quarantined by the engine). `SMALLINT`, `TINYINT`, `FLOAT`, `REAL`, `DECIMAL`, `NUMERIC` and `NUMBER` stay `PHYSICAL_TYPE_POLICY_REQUIRED`; `cast` into a non-numeric target is a `TRANSFORM_TYPE_MISMATCH` blocker, and a plain `identity` into a numeric target stays blocked. Unknown transformations, bounded physical types and missing required mappings remain blockers. Original Target metadata remains unchanged; no precision, length or key policy is invented.

The result is an inspection only, never a `mapping_release_package`. The current engine still requires separate release authorization, reviewed key policy, type-profile evidence, exact Silver/DQ scope and compatible physical Target schema. This module does not grant approval, activate a release, execute Spark, write Gold, or change the existing execution pipeline. Receipt digest consistency alone does not prove producer identity or current approval. A trusted caller must establish receipt provenance and refresh authority.

The module is mirrored into the existing Mapping notebook resources. No Fabric item creation or notebook execution is required for the pure Python tests.

Run from repository root:

```sh
python -m unittest discover -s tests -p test_column_mapping_delivery.py -v
python -m unittest discover -s tests -p test_notebook_builtin_resource_sync.py -v
```

## 전달본에서 개발용 릴리스 패키지까지 (DEV_FIXTURE 테스트)

`release_package_builder.build_release_package`는 점검 결과(`inspect_delivery`)를 `mapping_release_package`로 조립한다. 파일·네트워크·승인은 다루지 않는 순수 함수이고, 빠진 값을 채우지 않는다. 승인은 이 패키지의 정확한 `sha256`을 승인 Provider가 인정할 때만 성립하며, 개발 데이터는 `DEV_FIXTURE`로만 돌린다.

점검 결과가 읽는 선택 필드(없으면 해당 차단 사유가 남는다):

| 전달본 필드 | 결과 | 해소되는 차단 |
|---|---|---|
| `source.typeProfileSha256`와 Target v2 `mappingSource.typeProfileSha256` | `type_inference_ref.type_profile_sha256` (두 값은 같은 64자 hex여야 하고, 한쪽만 있으면 거부) | `TYPE_PROFILE_REQUIRED` |
| Target v2 `tables[].keyPolicy` = `{strategy, onDuplicateInBatch}` (**이름은 제안이며 AI팀 확인 전**) | `key_policies` (엔진의 `key_policy`) | `KEY_POLICY_REQUIRED` (PK 있는 모든 테이블에 있을 때) |

### 소스 없이 생성하는 PK (`GENERATE_ID`)

DEV가 원본 컬럼 링크 없는 타깃 PK를 `GENERATE_ID` + `migrationAction=APPLY`로 보낼 때의 계약이다. **필드 이름과 위치는 Fabric 제안이며, DEV 실물 payload와의 호환은 확인하지 않았다.** 합성 예시는 `tests/fixtures/mapping_generate_id/`에 있다.

| 문서 | 필드 | 값 |
|---|---|---|
| Target v2 `tables[].keyPolicy` | `strategy` | `GENERATE_ID` |
| | `onDuplicateInBatch` | `QUARANTINE_ALL` |
| | `prefix` (선택) | 영문·숫자·`_`·`-` 1~4자. `GENERATE_ID`일 때만 허용 |
| Target v2 `mappingRules[]` (PK 행) | `migrationAction` / `transferRule` | `APPLY` / `GENERATE_ID` |
| | `sourceColumnId`, `sourceColumn`, `sourceDataType` | null 또는 생략 |
| 컬럼 매핑 v1 `mappings[]` (같은 `mappingId`) | 소스 3필드 | null 또는 생략 |
| | `transform` | `operation: "generate_key"`, `argumentState: "provided"`, `args` 4키 모두 null |

허용 조건(하나라도 어기면 `DeliveryError`): 규칙이 `APPLY`이고 `transferRule`과 `operation`이 함께 생성을 뜻함(`generated_key_rule_mismatch`), 소스 필드가 비어 있음(`generated_key_source_forbidden`), 대상이 그 테이블의 유일한 PK이고 `keyPolicy.strategy`가 `GENERATE_ID`임(`generated_key_target_mismatch`). 타깃은 문자열이어야 하고 `VARCHAR(n)`이면 n ≥ 20이어야 한다(`GENERATED_KEY_DOES_NOT_FIT`). `HOLD`이거나 이 표시가 없는 규칙은 기존 링크 검사를 그대로 받으며, 규칙·링크가 모두 없는 필수·PK는 `REQUIRED_TARGET_UNMAPPED`로 남는다.

키 규칙과 Gold 적재 조건은 [mapping-run.md](mapping-run.md) 6절 "생성 키"를 본다.

조립 조건: `RELEASE_AUTHORIZATION_REQUIRED`와 `SILVER_DQ_GATE_REQUIRED`(실행 시 승인·게이트가 처리) 외의 차단 사유가 하나라도 있으면 조립하지 않는다. `mapping_release_id`는 호출자가 발급해 넘기며 만들어 내지 않는다. `target_model_id`는 `targetDecisionId`, `target_model_revision`은 `targetFingerprint`로 정했다(**합의 필요**).

### Fabric 개발 워크스페이스 실행 순서 (실행하지 않은 절차)

1. 선행: `__maps_meta_record_id`가 있는 Silver, `silver_load_history`에 `COMPLETED` snapshot, 성공한 DQ run이 있어야 한다. 없으면 `SOURCE_RECORD_ID_MISSING` 등으로 멈추는 것이 정상이다.
2. `007_mapping_run_blk` 노트북 리소스에 위 모듈을 동기화한다(`release_package_builder.py` 포함).
3. 아래 셀로 세 객체를 읽어 점검하고 패키지를 만든다. 합성 데이터 워크스페이스에서만 실행한다.

```python
# ===== 입력 =====
ROOT = ""            # abfss://<workspaceId>@onelake.dfs.fabric.microsoft.com/<lakehouseId>/Files/<prefix>
SCOPE = dict(customer_id="", batch_id="", target_version="", target_decision_id="",
             mapping_revision="", file_id="", source_schema_id="", source_schema_sha256="")
RELEASE_ID = "dev-release-001"       # 개발용. 운영에서는 릴리스 승인 주체가 발급
PACKAGE_DIR = ""     # 패키지를 쓸 Files 경로 (개발 전용)
# =================
from mapping_run.column_mapping_delivery import DeliveryScope, inspect_delivery
from mapping_run.release_package_builder import build_release_package
import json

scope = DeliveryScope(**SCOPE)
keys = scope.object_keys()   # receipt, mapping, target 순서. 최신 폴더 검색 금지
raw = [bytes(spark.read.format("binaryFile").load(f"{ROOT}/{k}").collect()[0]["content"]) for k in keys]
inspection = inspect_delivery(scope, *raw)
print("blockers:", inspection["blockers"])           # 외부 사유 2개만 남아야 조립 가능
built = build_release_package(inspection, mapping_release_id=RELEASE_ID)
uri = f"{PACKAGE_DIR}/{RELEASE_ID}.json"
notebookutils.fs.put(uri, built["package_text"], True)
print("fixture_package_uri =", uri)
print("fixture_package_sha256 =", built["package_sha256"])
print(json.dumps(built["request_fields"], ensure_ascii=False, indent=2))
```

4. `request_fields`에 `silver_snapshot_id`, `dq_run_id`, `dq_rule_revision`, `idempotency_key`를 채워 `request_json`으로 만들고, `authorization_mode=DEV_FIXTURE`, `environment=dev`, 위의 `fixture_package_uri`/`fixture_package_sha256`으로 `007_mapping_run` 노트북을 실행한다.
5. 기대 결과: 게이트가 Silver snapshot·스키마·DQ·타입 지문을 확인한 뒤 변환을 수행한다. 타입 지문이 현재 `file_type_inference`와 다르면 `TYPE_INFERENCE_CHANGED`로 멈춘다.
