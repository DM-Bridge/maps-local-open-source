# DQ 규칙 집계 `dq_check_result`

개발 DQ 노트북(`005_dq_run_blk`)은 일반 규칙 집계와 의미 타입 규칙 집계를 `LH_MAPS_META__dbo.dq_check_result` 한 테이블에 저장한다. 이전의 `dq_rule_result`·`dq_semantic_result`에는 더 이상 쓰지 않는다.

배포 기준 `Data_Pipeline_Validation/technical_dq`는 아직 두 이전 테이블에 쓴다. 두 노트북이 함께 쓰이는 동안에는 [전환](#전환) 절의 방식으로 조회한다.

## 행 단위와 키

키는 `dq_run_id + attempt_no + rule_id + scope_key`다.

| `scope_type` | `scope_key` | 행의 의미 | 생성 조건 (이전과 같음) |
|---|---|---|---|
| `FILE` | `FILE` | 파일에서 해당 규칙의 경고가 붙은 행 수 | 영향 행이 1건 이상인 규칙만 |
| `COLUMN` | `COLUMN:{column_position}` | 의미 타입이 확정된 컬럼 하나의 검사·정제 결과 | 대상 컬럼마다 항상 (실패가 0이어도) |

`rule_id`만으로는 행을 구분할 수 없다. 의미 규칙은 최종 실패가 있으면 `FILE` 행도 생기고, 같은 의미 타입의 컬럼이 여러 개면 `COLUMN` 행의 `rule_id`가 같다. 두 종류는 분모가 다르므로 **`scope_type`을 섞어 합산하지 않는다.**

## 컬럼

| 컬럼 | 타입 | `FILE` | `COLUMN` |
|---|---|---|---|
| `dq_run_id`, `file_id`, `source_batch_id`, `rule_id`, `scope_key`, `scope_type` | STRING | 값 | 값 |
| `attempt_no` | INT | 값 | 값 |
| `rule_set_version` | STRING | 기술 규칙 세트 버전 | NULL |
| `affected_row_count` | BIGINT | 경고가 붙은 행 수 | NULL |
| `evaluated_row_count` | BIGINT | 전체 공백 행을 뺀 행 수(candidate + 격리). 규칙의 대상 컬럼 수와 무관 | NULL |
| `warning_rate` | DOUBLE | `affected_row_count / evaluated_row_count` | NULL |
| `column_position` | INT | NULL | 컬럼 위치 |
| `column_name`, `semantic_type` | STRING | NULL | 컬럼명, 의미 타입 |
| `rule_version` | STRING | NULL | 의미 형식 규칙 버전 |
| `evaluated_count` | BIGINT | NULL | NULL·공백이 아닌 값 수 |
| `null_or_blank_count` | BIGINT | NULL | NULL·공백 값 수 |
| `initial_pass_count`, `initial_fail_count` | BIGINT | NULL | 원본 값 검사 결과 |
| `cleansed_pass_count` | BIGINT | NULL | 최초 실패 중 정제 후 통과 |
| `final_fail_count` | BIGINT | NULL | 정제 후에도 실패 |
| `final_result` | STRING | NULL | `final_fail_count > 0`이면 `FAIL`, 아니면 `PASS` |
| `recorded_at` | TIMESTAMP | 저장 시각(UTC) | 같은 저장의 모든 행이 같음 |

적용되지 않는 필드는 NULL, 적용되지만 0건이면 0이다.

## 저장 동작

- 두 집계를 합쳐 키 중복, 필수 값 누락, 실행 식별자를 확인한 뒤 쓴다. 확인에 실패하면 아무것도 쓰지 않는다.
- 기존 테이블에는 `replaceWhere`(`file_id`, `dq_run_id`, `attempt_no`) 한 번으로 해당 시도를 교체한다. 같은 시도를 다시 저장해도 중복이나 이전 규칙 행이 남지 않고, 다른 시도·파일은 그대로다.
- 테이블이 없으면 `file_id` 파티션으로 만든다(`append`).
- 빈 집계: 테이블이 없으면 빈 테이블을 만든다. 테이블이 있으면 해당 시도의 기존 행이 있을 때만 지우는 커밋을 만들고, 없으면 커밋하지 않는다. 이전에도 빈 집계는 기존 테이블에 커밋하지 않았지만, 같은 시도의 이전 행은 남았다. 이전에는 의미 대상이 없는 첫 파일이 `dq_semantic_result`를 만들지 않았고, 일반 규칙 테이블만 만들었다.
- 게시 성공 시도에 행이 없으면 "경고가 붙은 규칙도, 의미 타입 대상 컬럼도 없음"이다.
- 저장이 실패하면 `dq_run_history`에 `run_status=FAILED`, `failed_stage=CHECK_RESULT_SAVE`, `publish_status=NOT_PUBLISHED`를 남기고 격리·candidate 게시를 시작하지 않는다. `dq_semantic_detail` 저장 실패는 `SEMANTIC_DETAIL_SAVE`다. 이전 값 `RULE_RESULT_SAVE`, `SEMANTIC_RESULT_SAVE`는 개발 노트북에서 더 이상 기록하지 않는다.
- 집계가 저장된 뒤 게시 단계에서 실패한 시도의 행은 남는다. 조회는 항상 `dq_run_history`의 게시 상태로 거른다.

## 웹 조회

실행·게시 상태의 기준은 `dq_run_history`다. 아래는 SQL analytics endpoint(`LH_MAPS_META`)용 T-SQL이다.

파일의 현재 게시 시도를 고른다. 가장 최근 시도가 게시 완료일 때만 한 행을 돌려준다(`current_quarantine`, `silver_load`와 같은 기준).

```sql
-- [published-attempt]
SELECT dq_run_id, attempt_no
FROM (
    SELECT dq_run_id, attempt_no, run_status, publish_status,
           RANK() OVER (ORDER BY started_at DESC, attempt_no DESC) AS recency,
           COUNT(*) OVER (PARTITION BY started_at, attempt_no) AS same_moment
    FROM dbo.dq_run_history
    WHERE file_id = @file_id
) AS history
WHERE recency = 1 AND same_moment = 1
  AND run_status = 'SUCCEEDED' AND publish_status = 'CANDIDATE_PUBLISHED';
```

선택한 시도의 집계를 읽는다.

```sql
-- [check-result]
SELECT rule_id, scope_type, scope_key, column_position, column_name, semantic_type,
       rule_set_version, rule_version,
       affected_row_count, evaluated_row_count, warning_rate,
       evaluated_count, null_or_blank_count, initial_pass_count, initial_fail_count,
       cleansed_pass_count, final_fail_count, final_result
FROM dbo.dq_check_result
WHERE dq_run_id = @dq_run_id AND attempt_no = @attempt_no
ORDER BY rule_id, column_position;
```

## 전환

저장소의 코드·노트북·파이프라인에는 두 이전 집계 테이블을 읽는 곳이 없다. 웹·리포트처럼 저장소 밖의 조회자는 담당자 확인이 필요하다.

1. 개발 노트북을 `WS_MAPS_DEV`에 반영하고 파일 하나를 실행해 `dq_check_result`가 생기는지 확인한다.
2. SQL analytics endpoint에 새 테이블이 보이는지 확인한다.
3. 새 조회자는 위 두 쿼리를 쓴다. 이전 모양이 필요한 기존 조회자는 아래 뷰로 바꾼 뒤 순차적으로 옮긴다.
4. 배포 기준 노트북까지 전환하고 조회자가 모두 옮겨진 뒤에 이전 테이블 정리를 별도 작업으로 검토한다.

### 호환 뷰

이전 테이블과 이름이 겹치지 않는 T-SQL 뷰다. 실행 시도가 `dq_check_result`에 있으면 그 행을, 없으면 이전 테이블 행을 보여준다. 이전 테이블이 워크스페이스에 없으면 `UNION ALL` 아래를 빼고 만든다.

```sql
-- [view-rule]
CREATE OR ALTER VIEW dbo.v_dq_rule_result AS
SELECT dq_run_id, attempt_no, file_id, source_batch_id, rule_set_version, rule_id,
       affected_row_count, evaluated_row_count, warning_rate, recorded_at
FROM dbo.dq_check_result
WHERE scope_type = 'FILE'
UNION ALL
SELECT o.dq_run_id, o.attempt_no, o.file_id, o.source_batch_id, o.rule_set_version, o.rule_id,
       o.affected_row_count, o.evaluated_row_count, o.warning_rate, o.recorded_at
FROM dbo.dq_rule_result AS o
WHERE NOT EXISTS (
    SELECT 1 FROM dbo.dq_check_result AS n
    WHERE n.dq_run_id = o.dq_run_id AND n.attempt_no = o.attempt_no
);
```

```sql
-- [view-semantic]
CREATE OR ALTER VIEW dbo.v_dq_semantic_result AS
SELECT dq_run_id, attempt_no, file_id, source_batch_id, column_position, column_name,
       semantic_type, rule_id, rule_version, evaluated_count, null_or_blank_count,
       initial_pass_count, initial_fail_count, cleansed_pass_count, final_fail_count,
       final_result, recorded_at
FROM dbo.dq_check_result
WHERE scope_type = 'COLUMN'
UNION ALL
SELECT o.dq_run_id, o.attempt_no, o.file_id, o.source_batch_id, o.column_position, o.column_name,
       o.semantic_type, o.rule_id, o.rule_version, o.evaluated_count, o.null_or_blank_count,
       o.initial_pass_count, o.initial_fail_count, o.cleansed_pass_count, o.final_fail_count,
       o.final_result, o.recorded_at
FROM dbo.dq_semantic_result AS o
WHERE NOT EXISTS (
    SELECT 1 FROM dbo.dq_check_result AS n
    WHERE n.dq_run_id = o.dq_run_id AND n.attempt_no = o.attempt_no
);
```

한계: 이전 코드로 저장한 시도 번호를 새 코드에서 `attempt_no`로 직접 지정해 다시 실행하고 새 집계가 비어 있으면, 뷰에는 이전 행이 보인다. 노트북이 자동으로 번호를 올리는 기본 동작에서는 생기지 않는다.

### 과거 결과 조회 방안

| 방안 | 장점 | 단점 |
|---|---|---|
| 시도 단위 합치기(위 뷰, 권장) | 데이터 이동이 없다. 두 노트북이 함께 쓰이거나 코드를 되돌려도 맞다 | 이전 테이블을 유지해야 한다 |
| 전환일 기준 분기 | 조회가 단순하다 | 배포 노트북이 이전 테이블에 계속 쓰므로 날짜 하나로 나눌 수 없다. 모든 노트북 전환 뒤에만 가능 |
| 백필 | 테이블 하나만 읽는다. 이전 테이블을 정리할 수 있다 | 별도 적재 작업과 건수 검증이 필요하다. 이전 `FILE`/`COLUMN` 행에 `scope_key`를 만들어 넣어야 하고, 이전 실패 시도의 부분 결과도 판단해야 한다 |

백필과 이전 테이블 삭제는 이번 변경에 포함하지 않는다.

## `WS_MAPS_DEV` 확인 항목

로컬(Spark 3.5.3, Delta 3.2.1)에서 확인한 것과 별개로 Fabric에서 확인한다.

1. 첫 실행에서 `dq_check_result`가 `file_id` 파티션으로 생기고, SQL analytics endpoint에서 컬럼 타입과 NULL/0이 맞게 보인다.
2. 일반 규칙만 있는 파일과 의미 타입 파일을 실행해 `technical_dq`가 만든 이전 테이블 값과 비교한다(`rule_set_version`이 달라 `dq_run_id`와 규칙 판정은 다를 수 있으므로 같은 코드 기준의 지표만 비교).
3. `DESCRIBE HISTORY`에서 기존 테이블에 대한 시도당 쓰기 커밋이 1회다. 최초 생성 커밋과 Fabric의 자동 `OPTIMIZE` 커밋은 따로 센다.
4. 같은 `attempt_no` 재저장, 다음 시도, 다른 파일 보존을 확인한다.
5. 개발 테이블에 임시 `CHECK` 제약을 추가해 쓰기 실패를 만들고 `NOT_PUBLISHED`를 확인한 뒤 제약을 제거한다.
6. 파일을 병렬로 처리하는 경우 동시 쓰기 충돌과 재시도 로그를 확인한다.
7. SQL analytics endpoint의 동기화 지연: `dq_run_history`는 게시 완료인데 `dq_check_result`가 아직 비어 보이는 시간이 있는지 확인한다. 있으면 웹은 이를 "경고 없음"으로 표시하지 않도록 처리해야 한다.
