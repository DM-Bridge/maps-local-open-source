# Profiling 결과 테이블 통합 전환 절차

> 이 전환 뒤에는 표시용 컬럼 5개를 더하는 [두 번째 전환](profiling-display-types.md#스키마-전환)이 필요하다. 현재 004 코드는 두 전환을 모두 마친 30컬럼 테이블에만 저장한다.

`column_profile`(기본 통계)과 `column_conformance_profile`(형식 적합성)을 `LH_MAPS_META__profiling.column_profile` 한 테이블, 컬럼당 한 행으로 합친다. SQL은 [`sql/profiling_unify_column_profile.sql`](sql/profiling_unify_column_profile.sql)에 있다. 테이블 구조는 [Profiling v2](profiling.md)를 본다.

## 적용 전에 확인할 것

- **쓰는 노트북은 둘이다.** `004_profiling_blk`(Development)와 `004_profiling_run`(Validation)이 같은 테이블에 쓴다. 두 노트북과 Resources를 함께 갱신한다.
- **호출하는 파이프라인.** Git 기준으로 `PL_BRONZE`, `PL_Profiling_Test_min_원본_수정중`은 `004_profiling_run`을, `PL_SILVER Test1.0`은 `004_profiling_blk`를 호출한다.
- **Fabric에만 있는 파이프라인 변경(의존성·파라미터).** Git 업데이트 전에 Git에 반영한다. 연결 브랜치에 새 커밋이 있으면 일반 Commit은 업데이트 전까지 비활성화되므로, Source control의 **Commit to standalone branch**로 새 브랜치에 커밋한 뒤 `develop` 대상 PR로 병합한다. 업데이트는 브랜치 전체에 적용되고 항목을 고를 수 없으며, 같은 항목이 워크스페이스와 Git 양쪽에서 바뀌었으면 충돌을 해결해야 진행된다([Git integration process](https://learn.microsoft.com/en-us/fabric/cicd/git-integration/git-integration-process), [Git 시작](https://learn.microsoft.com/en-us/fabric/cicd/git-integration/git-get-started)).
- **`Profiling → Technical_dq` 성공 의존성.** 이 의존성이 있는 파이프라인에서는 Profiling이 실패하면 `Technical_dq`가 실행되지 않는다. 전환 중에는 해당 파이프라인 실행을 멈춘다.
- **조회자.** 저장소 안에서 두 테이블을 읽는 코드는 004 노트북뿐이다. 웹 백엔드, Power BI·semantic model, SQL analytics endpoint 뷰, 개인 노트북은 저장소에서 확인할 수 없으므로 담당자에게 확인한다.
  - `column_conformance_profile` 조회자: 배포 뒤에는 값이 **갱신되지 않는다**. 통합 테이블이나 호환 뷰로 바꿔야 한다.
  - `column_profile` 조회자: 기존 17개 컬럼의 이름·타입·순서는 그대로이고 뒤에 8개가 추가된다. `SELECT *` 결과를 위치로 읽거나 컬럼 수를 검사하는 코드는 수정이 필요하다.

## 적용 전 시험 (`WS_MAPS_DEV`)

실제 Delta에서의 범위 교체, 다른 파일 보존, 저장당 커밋 1회를 운영 테이블을 건드리기 전에 확인한다. 시험 테이블 `column_profile_verify`만 쓴다. 워크스페이스를 Git 업데이트하면 스키마 전환 전에 004 노트북이 바뀌므로, 새 코드는 업데이트 없이 시험한다.

1. 시험용 노트북을 만들고 004와 같은 Lakehouse(`LH_MAPS_Bronze` 기본, `LH_MAPS_META` 추가)를 연결한다. 이 노트북은 커밋하지 않는다.
2. 노트북 Resources의 `builtin/profiling/`에 병합된 `develop`의 `__init__.py`, `profiling_repository.py`, `profiling_distribution.py`, `profiling_functions.py`를 올린다.
3. 아래 셀을 실행한다.

```python
import os
import sys
from datetime import datetime

resource_base = notebookutils.nbResPath
if callable(resource_base):
    resource_base = resource_base()
sys.path.insert(0, os.path.join(resource_base, "builtin"))
from profiling.profiling_repository import save_profile_results

TEST_TABLE = "LH_MAPS_META__profiling.column_profile_verify"
assert not spark.catalog.tableExists(TEST_TABLE), "이전 시험 테이블이 남아 있다"


def records(file_id, column_count):
    now = datetime.utcnow()
    profiles = [{
        "batch_id": "verify-batch", "file_id": file_id, "schema_id": "verify-schema",
        "column_position": position, "column_name": f"c{position}",
        "inferred_data_type": "STRING", "total_count": 1, "null_count": 0, "empty_count": 0,
        "distinct_count": 1, "distinct_ratio": 1.0, "min_length": 1, "max_length": 1,
        "avg_length": 1.0, "min_value": None, "max_value": None, "profiled_at": now,
    } for position in range(1, column_count + 1)]
    conformance = [{
        **profile, "type_invalid_count": 0, "semantic_type": None, "semantic_status": None,
        "semantic_rule_version": None, "blank_count": 0, "standard_count": None,
        "normalizable_count": None, "invalid_count": None,
    } for profile in profiles]
    return profiles, conformance


def rows(file_id):
    return (spark.table(TEST_TABLE).where(f"file_id = '{file_id}'")
            .orderBy("column_position").collect())


def commits():
    """결과 쓰기 커밋 수. 자동 압축(OPTIMIZE)은 결과 쓰기가 아니다."""
    history = spark.sql(f"DESCRIBE HISTORY {TEST_TABLE}").collect()
    return len([row for row in history if row["operation"] != "OPTIMIZE"])


save_profile_results(spark, *records("file-a", 3), table_name=TEST_TABLE)
assert commits() == 1  # 최초 생성
save_profile_results(spark, *records("file-b", 2), table_name=TEST_TABLE)
assert commits() == 2
other_file = rows("file-b")
save_profile_results(spark, *records("file-a", 2), table_name=TEST_TABLE)  # 컬럼 감소 재실행
assert commits() == 3
assert [row["column_position"] for row in rows("file-a")] == [1, 2]
assert rows("file-b") == other_file

profiles, conformance = records("file-a", 2)
try:
    save_profile_results(spark, profiles, conformance[:1], table_name=TEST_TABLE)
except ValueError:
    pass
else:
    raise AssertionError("누락된 입력이 저장됐다")
assert commits() == 3 and len(rows("file-a")) == 2
display(spark.sql(f"DESCRIBE HISTORY {TEST_TABLE}")
        .select("version", "operation", "operationParameters", "operationMetrics"))
```

모든 `assert`가 통과해야 한다. 작업 이름(`operation`)은 런타임에 따라 다르게 표시될 수 있으므로 커밋 수와 데이터로 판단하고, 재실행 커밋의 `operationParameters`에 `batch_id`·`file_id` 조건이 남는지 함께 본다. 하나라도 실패하면 실제 테이블 전환을 진행하지 않는다. 확인한 뒤 시험 테이블과 시험용 노트북은 담당자가 정리한다. 이 셀은 저장 경로만 확인하며, 실제 집계는 전환 중 파일 1개 실행에서 확인한다.

## 적용 순서

| 순서 | 작업 | 실패하거나 중간에 멈추면 |
| --- | --- | --- |
| 1 | Profiling을 호출하는 파이프라인 실행과 수동 실행을 멈춘다 | 변경 없음 |
| 2 | SQL Step 0: 두 테이블의 현재 버전·행 수 기록, 키 중복 0건 확인 | 변경 없음 |
| 3 | SQL Step 1: 컬럼 8개 추가 (일회성) | 아래 되돌리기 |
| 4 | SQL Step 2: 같은 실행에서 나온 적합성 값 옮기기 | 다시 실행해도 된다(`type_invalid_count IS NULL`인 행만 갱신) |
| 5 | SQL Step 3: 행 수 유지, 미이관 목록, 값 차이 0건 확인 | 원인 확인 전에는 6으로 넘어가지 않는다 |
| 6 | SQL Step 4: 호환 뷰 생성 | 다시 실행해도 된다 |
| 7 | 워크스페이스 Git 업데이트로 두 004 노트북 반영 (브랜치의 다른 변경도 함께 적용된다) | 아래 되돌리기 |
| 8 | 파일 1개 실행 후 [파일 1개 실행 확인](#파일-1개-실행-확인) | 아래 되돌리기 |
| 9 | 웹 등 조회자를 바꾸고 [웹 조회 확인](#웹-조회-확인) | 실행을 재개하지 않는다 |
| 10 | 실행 재개 | |

3과 7 사이에 이전 코드가 실행되면 스키마 검증에서 실패하고 아무것도 저장하지 않는다. 반대로 새 코드를 3보다 먼저 실행해도 쓰기 전에 실패하므로 기존 결과가 남는다.

새 환경(`column_profile`이 없는 경우)은 SQL이 필요 없다. 첫 실행이 통합 스키마로 테이블을 만든다. 이 최초 생성도 커밋 1회다.

## SQL analytics endpoint

Spark SQL로 만든 뷰(Step 4)는 SQL analytics endpoint에 보이지 않는 것으로 알려져 있고, Lakehouse 설정에 따라 Spark 뷰 생성 자체가 지원되지 않을 수 있다(둘 다 이 저장소에서는 확인하지 못했다). 조회자가 SQL endpoint를 쓰면 endpoint에서 다음 T-SQL 뷰를 만든다. 컬럼 추가는 endpoint 메타데이터 동기화 뒤에 보인다.

```sql
CREATE VIEW profiling.v_column_conformance_profile AS
SELECT
    batch_id, file_id, schema_id, column_position, column_name, inferred_data_type,
    total_count, type_invalid_count, semantic_type, semantic_status, semantic_rule_version,
    null_count, blank_count, standard_count, normalizable_count, invalid_count, profiled_at
FROM profiling.column_profile
WHERE type_invalid_count IS NOT NULL;
```

## 파일 1개 실행 확인

대상 `batch_id`, `file_id`를 정하고 첫 셀을 실행한다. 그 파일로 004를 한 번 실행한 뒤 두 번째 셀을 실행한다.

```python
from pyspark.sql import functions as F

TABLE = "LH_MAPS_META__profiling.column_profile"
BATCH, FILE = "<batch_id>", "<file_id>"
target = (F.col("batch_id") == BATCH) & (F.col("file_id") == FILE)


def other_scopes():
    return (spark.table(TABLE).where(~target).groupBy("batch_id", "file_id")
            .agg(F.count(F.lit(1)).alias("rows"), F.max("profiled_at").alias("profiled_at"))
            .orderBy("batch_id", "file_id").collect())


version_before = spark.sql(f"DESCRIBE HISTORY {TABLE} LIMIT 1").first()["version"]
others_before = other_scopes()
```

```python
added = [row for row in spark.sql(f"DESCRIBE HISTORY {TABLE}").collect()
         if row["version"] > version_before and row["operation"] != "OPTIMIZE"]
assert len(added) == 1, added
assert other_scopes() == others_before

result = spark.table(TABLE).where(target)
assert result.count() == result.select("column_position").distinct().count() > 0
assert result.where("type_invalid_count IS NULL").count() == 0
display(result.drop("min_value", "max_value").orderBy("column_position"))
print(added[0]["operation"], added[0]["operationParameters"])
```

- 결과 행 수가 그 파일의 업무 컬럼 수와 같은지 확인한다.
- `column_conformance_profile`의 이력에는 새 커밋이 없어야 한다.
- 같은 파일을 한 번 더 실행해 두 셀이 다시 통과하는지 확인한다.
- 컬럼 추가(`ADD COLUMNS`)와 이관(`MERGE`) 이력은 일회성 작업이며 결과 쓰기와 구분한다.

## 웹 조회 확인

`column_conformance_profile`을 읽던 조회는 호환 뷰나 통합 테이블로 바꾼다. 통합 테이블을 직접 읽으면 `type_invalid_count IS NOT NULL` 조건을 둔다.

```sql
SELECT column_position, column_name, semantic_type, semantic_status,
       total_count, null_count, blank_count,
       standard_count, normalizable_count, invalid_count, type_invalid_count
FROM LH_MAPS_META__profiling.column_profile
WHERE batch_id = '<batch_id>' AND file_id = '<file_id>' AND type_invalid_count IS NOT NULL
ORDER BY column_position
```

- 8번에서 실행한 파일의 새 결과가 화면에 반영되는지 확인한다(이전 테이블을 읽으면 갱신되지 않는다).
- 검사하지 않은 컬럼의 NULL과 검사 결과 0이 화면에서 구분되는지 확인한다.
- 실행 중 조회해도 기본 통계와 적합성 값의 `profiled_at`이 한 행에서 함께 바뀐다.

## 이전 형태와 이전 이름

- 기존 `column_conformance_profile` 테이블은 삭제·교체하지 않는다. 전환 시점의 기록으로 남는다.
- 이전 이름을 그대로 써야 하는 조회자가 있으면, 모든 조회자 확인과 승인 뒤 별도 작업으로 기존 테이블 이름을 바꾸고 같은 이름의 뷰를 만든다. 이번 변경에는 포함하지 않는다.
- `column_profile`의 17개 컬럼만 정확히 필요한 조회자가 있으면 그 컬럼만 선택하는 뷰를 다른 이름으로 추가한다.

## 되돌리기

이전 코드는 17개 컬럼이 아니면 저장하지 않으므로, 코드만 되돌리면 Profiling 저장이 계속 실패한다.

1. 실행을 멈춘다.
2. `RESTORE TABLE LH_MAPS_META__profiling.column_profile TO VERSION AS OF <Step 0에서 기록한 버전>` — **전환 이후에 저장한 결과는 사라지므로** 담당자 승인 뒤 실행하고 해당 파일을 다시 프로파일링한다. `VACUUM` 보존 기간이 지나면 복원할 수 없을 수 있다.
3. 두 노트북을 이전 커밋으로 되돌린다. 이전 `column_conformance_profile`은 그대로이므로 별도 복원이 필요 없다.
4. 호환 뷰를 쓰는 조회자를 이전 테이블로 되돌린다.

## 동시 실행

결과 테이블은 파티션이 없다. 같은 테이블에 여러 Profiling을 동시에 실행하면 Delta 동시 쓰기 충돌로 실패할 수 있다(이전 MERGE 방식도 같은 제약이 있었다). 실패한 실행은 아무것도 저장하지 않으므로 다시 실행하면 된다. `PL_BRONZE`의 `ForEach_File`은 순차 실행이다.
