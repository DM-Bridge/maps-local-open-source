# Profiling 묶음 집계

`004_profiling_blk`와 `004_profiling_run`은 컬럼마다 Bronze를 다시 읽던 집계를 컬럼 묶음 단위로 실행합니다. 결과 값, `column_profile` 스키마, 파일당 Delta 커밋 1회는 바뀌지 않습니다. 비교 기준선은 `c53ee5d`(결과 테이블 통합 반영)입니다.

## 실행 구조

C는 업무 컬럼 수, S는 의미 타입 형식 검사 대상 컬럼 수입니다.

| 구분 | 변경 전 | 변경 후 |
| --- | --- | --- |
| 빈 입력 확인 | 1 | 1 |
| 기본 통계·고유값 | C (한 쿼리에 함께) | - |
| 의미 타입 적합성 | S | - |
| 통계·적합성 | - | ceil(C / 10) |
| 정확한 고유값 | - | ceil(C / 16) |
| Bronze를 읽는 action 합계 | 1 + C + S | 1 + ceil(C / 10) + ceil(C / 16) |

- 판정 표현식(NULL·Empty, 타입 변환, 날짜 파싱, DECIMAL 표기, `semantic_expressions`)은 그대로 쓰고 한 `agg`에 모으는 단위만 바꿨습니다.
- 고유값은 행을 `(컬럼 번호, 값)`으로 펼쳐(`inline`) `distinct` 후 컬럼별로 셉니다. 근사 집계가 아닙니다. 유효값이 없는 컬럼은 펼친 결과가 없으므로 0입니다.
- 캐시는 쓰지 않습니다.

## 측정 환경과 한계

| 항목 | 값 |
| --- | --- |
| 장비 | Windows 11, i7-1165G7(논리 8코어), RAM 15.7GB(측정 중 여유 약 2~4GB) |
| Spark | PySpark 4.3.0, `local[8]`, driver 2g, AQE on, shuffle partitions 200, ANSI on, Python 3.14.6 |
| 입력 | 합성 Bronze parquet 4개 파일, 대상 외 batch·file 행 20% 포함 |
| narrow / wide | 8컬럼·대상 100만 행(검사 3컬럼) / 120컬럼·대상 10만 행(검사 14컬럼) |
| stress | 120컬럼·대상 40만 행 (고유값 묶음 비교만) |

- **Fabric 측정이 아닙니다.** Fabric Runtime의 Spark 버전, Delta 읽기, executor 구성에서는 값이 달라집니다.
- Delta를 로컬에서 쓸 수 없어 **Delta 저장 시간은 측정하지 못했습니다.** 저장은 결합·검증까지만 실행하고 쓰기는 대체했으며 저장 코드는 바꾸지 않았습니다. META 테이블 조회도 대체했습니다.
- 장비의 loopback socket 오류를 피하려고 `collect()` 결과를 py4j 연결로 받았습니다. 변경 전후에 똑같이 적용했습니다.
- 로컬 장비의 실행 시간 편차가 큽니다. 같은 조건에서도 30% 넘게 차이 난 경우가 있고, 별도 실행끼리는 더 컸습니다. 방식 비교는 같은 실행 안의 값끼리 합니다.

## 지표 일치

| 비교 | 입력 | 결과 |
| --- | --- | --- |
| 기준 코드 ↔ 변경 코드 | narrow 3회, ANSI off 추가 비교 | `profiled_at`을 뺀 24개 필드 차이 0건 |
| 기준 코드 ↔ 변경 코드 | wide 2회 | 차이 0건 (ANSI on) |
| 기준 코드 ↔ 변경 코드 | 경계값 36컬럼, ANSI on·off | 차이 0건 |

경계값 입력에는 NULL, 빈 문자열, 공백, 탭·전각 공백, 타입 변환 실패, 존재하지 않는 날짜, 전부 NULL인 컬럼, 문자열이 아닌 물리 타입(int, double(NaN 포함), date, timestamp, boolean)이 들어 있습니다. 검사 결과가 0인 의미 타입 건수 10개와 미검사 NULL 28컬럼의 구분도 양쪽이 같았습니다.

## 변경 전후 성능 (로컬)

시간 단위는 초입니다. narrow는 3회 중앙값, wide는 2회 값입니다. 변경 전에는 기본 통계와 고유값이 같은 쿼리라 나눌 수 없습니다.

| 입력 | 구분 | 변경 전 | 변경 후 |
| --- | --- | --- | --- |
| narrow | 기본·적합성 집계 | 25.8 (컬럼별 쿼리 13.3 + 의미 타입 12.5, 고유값 포함) | 17.2 |
| narrow | 고유값 집계 | 위에 포함 | 3.7 |
| narrow | Delta 저장 | 미측정 | 미측정 |
| narrow | **전체** | **25.9** (22.0~31.0) | **21.5** (20.3~24.6) |
| wide | 기본·적합성 집계 | 90.3 / 100.4 (컬럼별 76.5 / 85.2 + 의미 타입 13.7 / 15.2, 고유값 포함) | 23.4 / 26.3 |
| wide | 고유값 집계 | 위에 포함 | 12.2 / 13.9 |
| wide | Delta 저장 | 미측정 | 미측정 |
| wide | **전체** | **90.4 / 100.6** | **41.9 / 47.9** |

변경 후의 전체 시간에는 두 집계 밖의 표현식 생성·빈 입력 확인 시간(narrow 약 1초, wide 6~8초)이 포함됩니다. 변경 전에는 표현식 생성이 컬럼별 쿼리 시간에 들어 있습니다.

참고로 변경 코드를 묶음 크기 1로 실행하면(컬럼별 실행을 두 단계로 분리) narrow는 통계 17.4 / 고유값 7.6 / 전체 26.0, wide는 통계 33.4~41.5 / 고유값 70.4~73.7 / 전체 109~123입니다.

| 입력 | Spark 지표 | 변경 전 | 변경 후 |
| --- | --- | --- | --- |
| narrow | job 수 | 32 | 7 |
| narrow | 읽은 레코드 (Bronze 스캔 횟수) | 13.2M (11회) | 2.4M (2회) |
| narrow | 셔플 쓰기 | 71.7MB | 52.5MB |
| wide | job 수 | 390 | 50 |
| wide | 읽은 레코드 (Bronze 스캔 횟수) | 16.1M (134회) | 2.4M (20회) |
| wide | 셔플 쓰기 | 133.7MB | 101.7MB |

스캔 횟수에는 일부만 읽는 빈 입력 확인 1회를 넣지 않았습니다. spill은 양쪽 모두 0입니다. narrow는 행당 계산(특히 의미 타입 정규식)이 대부분이라 스캔이 줄어도 시간 단축이 작습니다.

## 묶음 크기 근거

### 통계·적합성: 10컬럼

wide, 3회 중앙값입니다.

| 쿼리당 컬럼 | 1 | 5 | **10** | 20 | 30 | 40 | 60 | 120 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 쿼리 수 | 120 | 24 | **12** | 6 | 4 | 3 | 2 | 1 |
| 시간(초) | 37.3 | 25.9 | **24.0** | 28.7 | 32.1 | 31.2 | 36.3 | 37.2 |

- narrow(1·2·4·8컬럼)는 15.1~16.1초로 차이가 거의 없었습니다.
- 20컬럼이 모두 의미 타입 검사 대상인 경우(1회)에도 10개 묶음이 20개 묶음보다 빨랐습니다. `DATE_OF_BIRTH` 12.0초 / 16.6초, `PHONE` 6.1초 / 9.2초.
- 10컬럼 쿼리의 출력 필드는 64개(측정 입력 기준)입니다.

### 정확한 고유값: unpivot 16컬럼

실행 계획에서 여러 `countDistinct`를 한 `agg`에 넣으면 `Expand`가 각 행을 컬럼 수만큼 복제하고, 모든 고유값 표현식과 `gid`를 셔플 키로 씁니다. unpivot은 `Generate` 뒤 `(column_index, value)` 두 키만 셔플합니다.

wide(10만 행), 2~3회 중앙값입니다. 같은 실행에서 비교했습니다.

| 방식 | 시간(초) | 셔플 쓰기 | spill |
| --- | --- | --- | --- |
| `countDistinct` 1컬럼 | 82.8 | 74MB | 없음 |
| `countDistinct` 8컬럼 | 37.1 | 92MB | 없음 |
| `countDistinct` 16컬럼 | 28.8 | 105MB | 없음 |
| `countDistinct` 40컬럼 | 29.8 | 152MB | 없음 |
| `countDistinct` 120컬럼 (1회) | 122.8 | 100MB | 메모리 13.5GB, 디스크 180MB |
| unpivot 8컬럼 | 24.1 | 94MB | 없음 |
| unpivot 16컬럼 | 19.4 | 102MB | 없음 |
| unpivot 40컬럼 | 18.5 | 107MB | 없음 |

stress(40만 행), 2회 값입니다.

| 방식 | 시간(초) | 셔플 쓰기 | spill |
| --- | --- | --- | --- |
| **unpivot 16컬럼** | 23.9 / 27.2 | 356MB | 없음 |
| unpivot 40컬럼 | 35.4 / 38.4 | 379MB | 없음 |
| unpivot 120컬럼 | 56.4 / 61.3 | 218MB | 메모리 4.1GB, 디스크 318MB |
| `countDistinct` 16컬럼 | 29.7 / 39.3 | 372MB | 없음 |

10만 행의 별도 실행에서는 40·120컬럼이 16컬럼보다 약간 빨랐지만(11.4 / 10.2 / 11.7초), 행이 늘면 큰 묶음이 느려지고 spill이 생겨 16으로 정했습니다. 컬럼별 실행보다 셔플 바이트는 늘어납니다(고유값만 비교하면 74MB → 102MB). 변경 전 코드는 통계 버퍼까지 같이 셔플했으므로 전체 셔플은 위 표처럼 줄었습니다.

### 캐시: 적용하지 않음

고유값 쿼리들에 대해 필터 결과를 `MEMORY_AND_DISK`로 캐시해 비교했습니다(캐시 생성 시간 포함).

| 입력·방식 | 캐시 없음 | 캐시 |
| --- | --- | --- |
| narrow `countDistinct` 4컬럼 | 5.6 | 8.2 |
| narrow unpivot 8컬럼 | 4.8 | 6.8 |
| wide `countDistinct` 8컬럼 | 37.1 | 42.7 |
| wide unpivot 40컬럼 | 18.5 | 22.9 |

wide `countDistinct` 16컬럼은 28.8 / 30.1초로 편차 안이었습니다. 이득이 확인되지 않아 적용하지 않았습니다. 확정한 unpivot 16컬럼의 캐시와, 통계 단계까지 한 캐시를 공유하는 경우는 측정하지 않았습니다.

## Fabric 검증

`WS_MAPS_DEV`에서 컬럼이 적은 파일과 많은 파일을 하나씩 골라 확인합니다.

1. **변경 전 코드를 반영하기 전에** 대상 `batch_id`·`file_id`로 노트북을 3회 실행해 셀 소요 시간을 적고, 마지막 실행의 테이블 버전을 기록합니다(`DESCRIBE HISTORY LH_MAPS_META__profiling.column_profile`).
2. 변경 코드를 반영해 같은 입력으로 3회 실행합니다. 같은 Spark 세션 크기를 사용합니다.
3. 두 버전의 값을 비교합니다. 기대 결과는 행 수가 업무 컬럼 수와 같고 차이가 `0 0`인 것입니다.

```python
from pyspark.sql import functions as F

TABLE = "LH_MAPS_META__profiling.column_profile"

def rows(version):
    return (spark.sql(f"SELECT * FROM {TABLE} VERSION AS OF {version}")
            .filter((F.col("batch_id") == batch_id) & (F.col("file_id") == file_id))
            .drop("profiled_at"))

before, after = rows(BEFORE_VERSION), rows(AFTER_VERSION)
print(before.count(), after.count(),
      before.exceptAll(after).count(), after.exceptAll(before).count())
```

4. `DESCRIBE HISTORY`에서 실행 한 번에 쓰기 커밋이 하나만 늘었는지 확인합니다.
5. 출력의 `Profiling timing:`(통계·고유값·Delta 저장 초)과 셀 전체 시간을 적고, Spark UI에서 job 수, 읽은 레코드, 셔플 읽기·쓰기, spill을 비교합니다.
6. 집계 실패 시 이전 결과 보존을 확인합니다. 새 커밋이 없고 3의 비교가 그대로여야 합니다.

```python
from profiling import profiling_runner

original = profiling_runner.count_distinct_values

def fail(*_):
    raise RuntimeError("injected")

profiling_runner.count_distinct_values = fail
try:
    profiling_runner.run_profiling(spark, bronze_df, batch_id, file_id)
except profiling_runner.ProfilingExecutionError as error:
    print(error)
finally:
    profiling_runner.count_distinct_values = original
```
