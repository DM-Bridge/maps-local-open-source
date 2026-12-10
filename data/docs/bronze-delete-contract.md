# Bronze 반려 삭제 — 웹 백엔드 연동 계약

대상 Fabric 항목: `PL_BRONZE_DELETE` (개발 검증용: `PL_BRONZE_DELETE Test`). 상세 동작은 `docs/bronze-delete.md`.

## 1. 책임 분담

| 단계 | 담당 | 내용 |
|---|---|---|
| 1 | 웹 | 반려 가능 상태(스키마 메타데이터 생성·프로파일링 실행 요청 전) 확인 |
| 2 | 웹 | 같은 파일·배치의 재적재, `PL_BRONZE` 재실행, 프로파일링 시작 차단 (취소 처리 중 상태) |
| 3 | 웹 | Landing 원본 삭제 |
| 4 | 웹 → Fabric | **파일마다** `PL_BRONZE_DELETE` 호출 |
| 5 | 웹 | 실행 ID가 `Completed`인 것을 확인한 뒤 취소 완료로 전환 |
| 6 | 웹 | 실패 시 같은 식별자로 4~5만 재시도 (1~3 반복 안 함) |

Fabric은 Bronze 테이블 1건만 삭제한다. Landing, 웹 상태, 다른 Lakehouse(Silver 등)의 데이터는 건드리지 않는다. 삭제 기록 원장(`LH_MAPS_META__schema_registry.bronze_delete_ledger`)만 새로 쓴다. 호출 순서는 3 → 4를 지켜야 한다(Fabric은 Landing에 의존하지 않는다).

## 2. 입력 (파일 1건당 1회 호출)

| 필드 | 형식 | 설명 |
|---|---|---|
| `file_id` | 소문자 하이픈 UUID (예: `0b6f1c1e-3d2a-4c5b-9e7f-1a2b3c4d5e6f`) | 적재 때 웹이 발급해 `files`로 전달한 값. 대문자·하이픈 없음은 거부 |
| `batch_id` | UUID | 해당 파일이 적재된 배치 |
| `customer_id` | UUID (36자) | 해당 파일의 고객 |

세 값 모두 **적재 시 웹이 Fabric에 넘긴 값 그대로** 보내야 한다(대소문자 포함 문자열 일치로 비교). 앞뒤 공백, 빈 값, 누락은 실패한다. 테이블명·경로·Lakehouse는 보낼 수 없다.

배치 단위로 반려해도 배치의 `file_id` 목록(웹이 적재 때 보관한 값, Landing 목록 아님)으로 파일마다 호출한다. **순차 호출을 권장한다.** 삭제 원장(Delta 테이블)에 동시에 쓰면 동시성 충돌로 일부 실행이 `Failed`가 될 수 있다(재호출하면 성공). 병렬로 호출한다면 동시 실행 수를 작게 제한하고 실패를 재시도한다.

### 호출 예 (Fabric Job Scheduler API)

```http
POST https://api.fabric.microsoft.com/v1/workspaces/{workspaceId}/items/{pipelineItemId}/jobs/instances?jobType=Pipeline
Content-Type: application/json

{
  "executionData": {
    "parameters": {
      "file_id": "0b6f1c1e-3d2a-4c5b-9e7f-1a2b3c4d5e6f",
      "batch_id": "11111111-2222-3333-4444-555555555555",
      "customer_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    }
  }
}
```

- `{pipelineItemId}`는 워크스페이스의 실제 항목 ID다(Git의 logicalId 아님). 환경별 값은 Fabric에서 확인해 설정으로 관리한다.
- 응답 `202`의 `Location` 헤더가 실행(job instance) 조회 URL이다. 이 값을 **Fabric 실행 ID**로 보관한다.
- 호출 경로와 `status` 값은 Fabric REST 문서 기준이며, 이 저장소에서는 실제 호출로 확인하지 못했다. `WS_MAPS_DEV`에서 확인한다.

## 3. 결과 판정

`GET .../jobs/instances/{jobInstanceId}`의 `status`로 판단한다.

| status | 의미 | 웹 처리 |
|---|---|---|
| `NotStarted`, `InProgress` | 진행 중 | 대기·폴링 |
| `Completed` | 삭제 성공 또는 이미 삭제됨(유효한 요청) | 이 파일 완료. 배치의 모든 파일이 `Completed`이면 취소 완료 |
| `Failed` | 실패 (`failureReason` 참고) | 4절 재시도 |
| `Cancelled`, `Deduped` | 실행되지 않음 | 새로 호출 |

`Completed` 하나로 "삭제 성공"과 "이미 삭제됨"을 모두 성공 처리한다. 둘을 구분할 필요는 없다. 호출 요청의 HTTP 202는 성공이 아니라 접수일 뿐이다.

## 4. 실패와 재시도

| 실패 원인 | 삭제 여부 | 재시도 |
|---|---|---|
| 입력 누락·형식 오류 | 삭제 안 함 | 입력을 고쳐 재호출 |
| 파일·배치·고객 소속 불일치, 근거 부족 | 삭제 안 함 | **재시도로 해결되지 않음.** 웹 보관 값을 점검, 필요 시 Fabric 담당자 확인 |
| 대상 테이블 없음 + 삭제 기록(원장) 없음 | 해당 없음 | 배포 전에 이미 삭제된 건이거나 잘못된 `file_id`. 담당자 확인 |
| 외부 테이블 | 삭제 안 함 | 재시도로 해결되지 않음. 담당자 확인 |
| 카탈로그 조회·권한·삭제 오류, 원장 동시성 충돌 | 삭제 안 됐거나 일부만 진행 | **같은 식별자로 재호출** (멱등) |

재시도 규칙:
- 같은 `file_id`·`batch_id`·`customer_id`로 호출하면 안전하다. 이미 삭제됐으면 `Completed`다.
- Landing은 이미 삭제된 상태에서 재시도한다. 복구하거나 다시 올릴 필요 없다.
- 같은 파일에 대해 동시에 두 번 호출하지 않는다(파일당 한 번에 하나만 진행).
- 자동 재시도는 권한·일시적 오류에 한해 횟수 제한을 두고, 소속 불일치류는 즉시 사람에게 넘긴다.

## 5. `file_id` 재사용 금지 (웹이 보장)

Fabric은 적재 실행 ID를 저장하지 않아, 같은 `file_id`로 다시 적재된 새 테이블과 이전 삭제 요청을 구분하지 못한다. 안전장치로 "삭제 완료 기록이 있는데 같은 `file_id` 테이블이 다시 존재"하면 삭제하지 않고 실패시킨다. 그러므로:
- 재업로드마다 **새 `file_id`를 발급**한다(권장).
- 취소 처리 중인 파일의 재적재를 차단한다(2단계).
- 취소 완료된 `file_id`를 다시 쓰지 않는다.

## 6. 웹이 보관해야 하는 값

- 파일별 `file_id`, `batch_id`, `customer_id` (적재 때 사용한 값 그대로)
- 파일별 Fabric 삭제 실행 ID와 마지막 `status`/`failureReason`
- 취소 처리 상태(재적재·프로파일링 차단용)

## 7. 배포 전 확인 (연동 테스트 전)

- 환경별 `PL_BRONZE_DELETE` 항목 ID와 호출 계정의 실행 권한.
- Fabric 실행 계정의 `LH_MAPS_META__schema_registry` 쓰기 권한(삭제 원장 생성).
- 시나리오: 같은 배치 두 파일 중 한 건 삭제 → 다른 파일 테이블 유지, 동일 요청 재호출 → `Completed`, 잘못된 `customer_id` → `Failed`.
