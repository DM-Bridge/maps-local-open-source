# AI팀 요청: 전달 계약 3건 확정

Fabric Mapping은 `inspect_delivery`(결합 Target v2 + 컬럼 매핑 v1 + receipt)로 전달본을 읽습니다.
인수 문서(2026-11-25) 기준으로 아래 3건이 전달 계약에 아직 없거나 정해지지 않았습니다.
각 항목은 Fabric 쪽 제안이며, 다르게 하실 부분은 알려 주세요. 실행 승인과 `executionAllowed: false`는 바뀌지 않습니다.

## 1. `keyPolicy` 필드

업무 키 정책은 웹이 보내고, Fabric 엔진은 그 정책의 PK 검증만 수행합니다.

**제안 위치:** 결합 Target v2의 `tables[]` 항목 안.

```json
{
  "tableId": "TEST1",
  "tableName": "TEST1",
  "keyPolicy": {
    "strategy": "FROM_SOURCE",
    "onDuplicateInBatch": "QUARANTINE_ALL"
  },
  "columns": [ ... ]
}
```

| 필드 | 허용 값 | 의미 |
|---|---|---|
| `strategy` | `FROM_SOURCE` | PK 값을 소스 컬럼에서 그대로 가져옴 |
| `onDuplicateInBatch` | `QUARANTINE_ALL` | 같은 배치에서 PK가 같은 행은 모두 격리 |

- PK가 있는 테이블은 `keyPolicy`가 필수입니다. 없으면 Fabric은 `KEY_POLICY_REQUIRED`로 막고 값을 만들어 채우지 않습니다.
- 현재 엔진은 위 두 값만 구현했습니다. 새 ID 발급, 기존 키 조회, 다른 중복 처리 방식은 거부합니다. 필요하면 먼저 알려 주세요.
- PK 컬럼이 비어 있거나 매핑되지 않으면 해당 행(또는 계획)이 거부됩니다. 고객명처럼 중복될 수 있는 컬럼을 PK로 쓰면 중복 행이 모두 격리됩니다.

**확인 요청**
1. 위치(`tables[].keyPolicy`)와 필드 이름이 맞나요?
2. `keyPolicy`가 바뀌면 `mappingRevision`(또는 Target 판본)이 바뀌나요? 실행 결과가 달라지므로 바뀌어야 합니다.

## 2. `parse_boolean` 변환

문자열 소스를 BOOLEAN 대상에 넣을 때 쓰는 연산입니다. `COPY`(`identity`)는 STRING을 내므로 BOOLEAN 대상에는 계속 막힙니다.

**컬럼 매핑 v1의 `transform`:**

```json
{
  "operation": "parse_boolean",
  "argumentState": "provided",
  "reasonCode": "none",
  "args": {
    "sourceFormat": null,
    "constantValue": null,
    "valueMap": { "Y": true, "N": false },
    "codeGroupId": null
  }
}
```

| 규칙 | 내용 |
|---|---|
| 값 표 | `valueMap`의 키는 문자열, 값은 JSON `true`/`false` |
| 키 조건 | 비어 있거나 앞뒤에 공백이 있으면 거부 |
| 비교 | 원본 값의 앞뒤 공백을 지운 뒤 대소문자 구분 정확 일치. `y`, `yes`, `1`, `true`는 표에 없으면 변환되지 않음 |
| 빈 값 | NULL |
| 표에 없는 값 | 해당 행 격리(`VALUE_MAP_UNMAPPED`). 기본값 없음 |
| 대상 타입 | BOOLEAN(`BOOLEAN`, `BOOL`, `BIT`)만 가능 |
| 다른 연산 | `valueMap`은 `parse_boolean`에서만 허용하고, 그 외 연산에서는 null이어야 함 |
| 값 표를 못 정했을 때 | `operation: null`, `argumentState: "unresolved"`로 보내면 실행이 차단됨 (`COPY`로 대체하지 않음) |

**확인 요청**
1. 연산 이름 `parse_boolean`과 `valueMap`에 불리언 값을 넣는 방식이 가능한가요?
2. `MKT_AGR_YN`의 값 표(`Y`/`N` 외에 소문자, 빈 값, 그 밖의 값)는 업무 소유자가 확정해야 합니다. 누가 어떤 경로로 확정해 전달하나요?

## 3. `type_profile_sha256` 위치와 계산

AI팀이 제공하고, Fabric 계산식에 맞추기로 한 값입니다. 전달본에서의 위치를 정해야 합니다.

**제안 위치:** 컬럼 매핑 v1의 `source` 객체, `sourceSchemaSha256` 옆.

```json
"source": {
  "sourceSchemaId": "...",
  "sourceSchemaSha256": "...",
  "sourceSchemaRevision": "...",
  "typeProfileSha256": "<64자 소문자 hex>",
  ...
}
```

**계산식 (Fabric `compute_type_profile_sha256` 기준)**
1. 입력: `file_schema` JSON의 `columns[]`
2. 컬럼마다 `column_position`(정수, 1부터), `column_name`, `inferred_data_type`, `inference_status` 네 필드만 사용. 샘플 수, 사유, 방법, `source_data_type`, `nullable`은 제외
3. `column_position` 오름차순
4. JSON 직렬화: 키 정렬, 구분자 `,` `:`(공백 없음), 한글 이스케이프 없음(`ensure_ascii=false`), UTF-8
5. 그 바이트의 SHA-256 소문자 hex

`inferred_data_type`은 NULL이 아니고, `inference_status`는 `SUCCESS`, `NO_DATA`, `UNKNOWN`, `ERROR` 중 하나입니다.

**검증 벡터** (같은 입력으로 아래 해시가 나와야 합니다)

| column_position | column_name | inferred_data_type | inference_status |
|---|---|---|---|
| 1 | 고객명 | STRING | SUCCESS |
| 2 | BRTH_YMD | DATE | SUCCESS |
| 3 | MKT_AGR_YN | STRING | NO_DATA |

정규화 JSON:

```
[{"column_name":"고객명","column_position":1,"inference_status":"SUCCESS","inferred_data_type":"STRING"},{"column_name":"BRTH_YMD","column_position":2,"inference_status":"SUCCESS","inferred_data_type":"DATE"},{"column_name":"MKT_AGR_YN","column_position":3,"inference_status":"NO_DATA","inferred_data_type":"STRING"}]
```

기대 해시:

```
05c25e85063306d1c5430f86663171b758f5979dc7420bea43ec5de36fbb0739
```

**확인 요청**
1. 위치(`source.typeProfileSha256`)가 맞나요? 다른 위치가 낫다면 알려 주세요.
2. 계산에 쓴 `file_schema` JSON은 어느 시점의 것인가요? 타입 추론 결과는 제자리에서 갱신될 수 있어, 계산 시점의 값이 Fabric의 현재 값과 다르면 실행이 중단됩니다.
3. 값이 `mappingRevision` 스냅샷에 포함되나요?

## 참고: Fabric이 하지 않는 것
- 빠진 값을 추정하거나 기본값으로 채우지 않습니다.
- 파일의 `executionAllowed`, `mappingStatus`로 실행을 허용하지 않습니다. 승인은 별도 경로입니다.
- 위 필드가 정해지기 전까지는 해당 항목이 없는 전달본은 `blockers`로 표시되고 실행되지 않습니다.
