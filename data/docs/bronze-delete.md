# Bronze 반려 파일 삭제 (`PL_BRONZE_DELETE`) — 웹팀 전달용

파일 1건당 한 번 호출한다. 대상은 `LH_MAPS_Bronze__dbo.bronze_file_{file_id 하이픈 제거}` 하나뿐이다.

## 입력 JSON (세 값 모두 필수 문자열)

```json
{
  "parameters": {
    "file_id": "0b6f1c1e-3d2a-4c5b-9e7f-1a2b3c4d5e6f",
    "batch_id": "11111111-2222-3333-4444-555555555555",
    "customer_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
  }
}
```

- `file_id`는 소문자 하이픈 UUID여야 한다(적재와 같은 규칙). 대문자·하이픈 없음은 실패한다.
- 다른 입력(Lakehouse·테이블명·경로)은 받지 않는다.

## 성공·실패 확인

Fabric 실행 ID(Job instance)의 최종 상태로 판단한다.

- `Completed`: 노트북 exit 값이 `{"status": "DELETED"}` 또는 `{"status": "ALREADY_DELETED"}`. 둘 다 취소 완료 처리 가능.
- `Failed`: 입력 오류, 소속 불일치·확인 불가, 카탈로그·권한·삭제 오류. 삭제하지 않았거나 일부만 진행됐을 수 있으니 아래 재시도 절차를 따른다.

## Landing만 삭제된 경우의 재시도

같은 `file_id`·`batch_id`·`customer_id`로 Fabric 단계만 다시 호출한다. Landing 원본에 의존하지 않는다.

- 삭제 도중 실패(DROP 실패): 테이블이 남아 있으므로 재검증 후 삭제한다.
- DROP 후 원장 갱신 실패: 테이블이 없어도 원장으로 확인해 `ALREADY_DELETED`로 성공한다.

## 소속 검증 근거

1. Bronze 테이블의 계보 컬럼(`__maps_meta_file_id/batch_id/customer_id`) 전체 행이 요청과 일치.
2. 현재 0행이면 같은 테이블의 가장 최근 비어 있지 않은 Delta 버전의 계보 컬럼(최대 50버전). VACUUM 등으로 없으면 **실패**.
3. 테이블이 이미 없으면 이 파이프라인이 삭제 직전에 남긴 원장 `LH_MAPS_META__schema_registry.bronze_delete_ledger`(`DELETING`/`DELETED`). 원장이 없으면 유효한 반려 요청인지 알 수 없으므로 **실패**한다.

기존에는 file_id ↔ customer/batch를 삭제 후에도 보관하는 메타데이터가 없었다(`file_schema_mapping`은 file_id만 보관). 그래서 삭제 원장을 새로 추가했다. 이 방식의 한계: 이 기능 배포 **이전**에 이미 삭제된 테이블은 원장이 없어 재시도가 실패한다.

## file_id 재사용

Fabric은 적재 실행 ID를 테이블에 저장하지 않아 같은 `file_id`의 새 적재와 이전 요청을 구분할 수 없다. 대신 안전장치를 둔다: 원장이 `DELETED`인데 같은 `file_id` 테이블이 다시 존재하면 삭제하지 않고 실패한다.
웹 백엔드는 업로드마다 새 `file_id`를 발급하거나, 취소 처리 중인 파일의 재적재·프로파일링을 차단해야 한다. 같은 `file_id`를 의도적으로 재사용하려면 원장 행을 정리하는 운영 절차가 필요하다.

## 테이블 유형

관리형(MANAGED)만 `DROP TABLE`로 삭제한다(적재가 `saveAsTable`로 만들므로 현재 모두 관리형). 외부 테이블은 데이터 경로의 소유를 검증할 근거가 없어 삭제하지 않고 실패한다.

## Fabric에서 확인할 항목 (저장소만으로 검증 불가)

- `DESCRIBE TABLE EXTENDED`의 `Type`이 실제로 `MANAGED`로 나오는지.
- 노트북 default lakehouse에서 `LH_MAPS_META__schema_registry` 쓰기 권한(원장 `CREATE TABLE`/`MERGE`).
- 0행 테이블에서 `VERSION AS OF` 조회와 `DESCRIBE HISTORY`가 동작하는지.
- 존재하지 않는 테이블의 오류 메시지에 `TABLE_OR_VIEW_NOT_FOUND`가 포함되는지(다르면 "없음"이 아니라 실패로 처리됨).
- 같은 배치 두 파일 중 한 건 삭제 시 다른 테이블이 남는지, 파이프라인 `PL_BRONZE_DELETE`의 노트북 연결(logicalId `c399611f-...`).

## 배치 단위 반려

웹이 배치 단위로 반려해도 Fabric은 파일 단위로 호출한다. 웹이 적재 때 보관한 `file_id` 목록으로 파일마다 `PL_BRONZE_DELETE`를 한 번씩 호출하고(`batch_id`는 공통), 모든 실행이 `Completed`이면 배치 취소를 완료한다. 일부만 실패하면 실패한 파일만 같은 식별자로 재호출한다. 이미 삭제된 파일은 `ALREADY_DELETED`로 성공하므로 전체 재호출도 안전하다. Landing 목록으로 파일 목록을 만들면 안 된다.
