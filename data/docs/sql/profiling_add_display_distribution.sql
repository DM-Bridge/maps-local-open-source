-- column_profile에 표시용 유형·값 분포 컬럼 5개를 추가한다 (docs/profiling-display-types.md).
-- 전제: 통합 전환(profiling_unify_column_profile.sql)이 끝나 컬럼이 25개인 테이블.
-- 세미콜론 단위로 하나씩 실행한다.
-- DESCRIBE HISTORY와 Step 1은 Spark SQL이므로 노트북(%%sql)에서 실행한다.
-- SELECT 두 개는 노트북과 SQL analytics endpoint(T-SQL) 양쪽에서 실행할 수 있다.

-- Step 0. 되돌릴 버전(Spark SQL)과 전환 전 상태를 기록한다.
DESCRIBE HISTORY LH_MAPS_META__profiling.column_profile LIMIT 1;

SELECT SUM(row_count) AS rows_before,
       COUNT(*) AS scopes_before,
       MAX(last_at) AS last_profiled_at
FROM (
    SELECT batch_id, file_id, COUNT(*) AS row_count, MAX(profiled_at) AS last_at
    FROM LH_MAPS_META__profiling.column_profile
    GROUP BY batch_id, file_id
) AS scopes;

-- Step 1. 컬럼 추가 (일회성, Spark SQL). 순서를 바꾸면 Profiling의 스키마 검증이 실패한다.
ALTER TABLE LH_MAPS_META__profiling.column_profile ADD COLUMNS (
    display_type STRING,
    display_type_reason STRING,
    display_rule_version STRING,
    value_distribution_status STRING,
    value_distribution STRING
);

-- Step 2. 행·범위 수가 Step 0과 같고, judged_rows가 0인지 확인한다.
SELECT SUM(row_count) AS rows_after,
       COUNT(*) AS scopes_after,
       MAX(last_at) AS last_profiled_at,
       SUM(judged) AS judged_rows
FROM (
    SELECT batch_id, file_id, COUNT(*) AS row_count, MAX(profiled_at) AS last_at,
           COUNT(display_rule_version) AS judged
    FROM LH_MAPS_META__profiling.column_profile
    GROUP BY batch_id, file_id
) AS scopes;
