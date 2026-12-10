-- One-time migration: column_profile + column_conformance_profile -> column_profile.
-- Spark SQL. Run it step by step in a Fabric notebook, at deployment time, with
-- every Profiling run stopped. Procedure and rollback:
-- docs/profiling-unified-table-migration.md
-- Nothing here drops, renames or replaces a physical table.
--
-- Which steps apply:
--   column_profile missing              -> skip 0-4; the first new run creates the table
--   column_conformance_profile missing  -> run 0 (column_profile only), 1 and 4

-- ---------------------------------------------------------------- Step 0. Precheck
-- Note the latest version of both tables; step 1 is rolled back to it.
DESCRIBE HISTORY LH_MAPS_META__profiling.column_profile LIMIT 1;
DESCRIBE HISTORY LH_MAPS_META__profiling.column_conformance_profile LIMIT 1;
-- Must show the 17 basic columns only. If the new columns exist, step 1 already ran.
DESCRIBE TABLE LH_MAPS_META__profiling.column_profile;
SELECT COUNT(*) AS profile_rows FROM LH_MAPS_META__profiling.column_profile;
-- Both queries must return no rows. Stop and investigate otherwise.
SELECT batch_id, file_id, column_position, COUNT(*) AS duplicates
FROM LH_MAPS_META__profiling.column_profile
GROUP BY batch_id, file_id, column_position HAVING COUNT(*) > 1;
SELECT batch_id, file_id, column_position, COUNT(*) AS duplicates
FROM LH_MAPS_META__profiling.column_conformance_profile
GROUP BY batch_id, file_id, column_position HAVING COUNT(*) > 1;

-- ---------------------------------------------------------------- Step 1. Add columns
-- Metadata-only change. Existing rows are kept and read NULL in the new columns.
ALTER TABLE LH_MAPS_META__profiling.column_profile ADD COLUMNS (
    type_invalid_count BIGINT,
    semantic_type STRING,
    semantic_status STRING,
    semantic_rule_version STRING,
    blank_count BIGINT,
    standard_count BIGINT,
    normalizable_count BIGINT,
    invalid_count BIGINT
);

-- ---------------------------------------------------------------- Step 2. Carry over conformance
-- Only rows written by the same run are copied (same profiled_at). A pair left
-- half-updated by the old two-write flow stays NULL and is listed in step 3.
MERGE INTO LH_MAPS_META__profiling.column_profile AS t
USING LH_MAPS_META__profiling.column_conformance_profile AS s
ON t.batch_id = s.batch_id
    AND t.file_id = s.file_id
    AND t.column_position = s.column_position
    AND t.schema_id = s.schema_id
    AND t.column_name = s.column_name
    AND t.inferred_data_type = s.inferred_data_type
    AND t.total_count = s.total_count
    AND t.null_count = s.null_count
    AND t.profiled_at = s.profiled_at
WHEN MATCHED AND t.type_invalid_count IS NULL THEN UPDATE SET
    t.type_invalid_count = s.type_invalid_count,
    t.semantic_type = s.semantic_type,
    t.semantic_status = s.semantic_status,
    t.semantic_rule_version = s.semantic_rule_version,
    t.blank_count = s.blank_count,
    t.standard_count = s.standard_count,
    t.normalizable_count = s.normalizable_count,
    t.invalid_count = s.invalid_count;

-- ---------------------------------------------------------------- Step 3. Verify
-- Same value as profile_rows in step 0.
SELECT COUNT(*) AS profile_rows FROM LH_MAPS_META__profiling.column_profile;
-- Conformance rows that were not carried over. Expected: no rows. Each listed
-- scope needs a Profiling re-run (or a decision to leave it in the old table only).
SELECT s.batch_id, s.file_id, s.column_position, s.profiled_at AS conformance_profiled_at,
    t.profiled_at AS profile_profiled_at
FROM LH_MAPS_META__profiling.column_conformance_profile AS s
LEFT JOIN LH_MAPS_META__profiling.column_profile AS t
    ON t.batch_id = s.batch_id AND t.file_id = s.file_id
    AND t.column_position = s.column_position
WHERE t.type_invalid_count IS NULL OR NOT (t.profiled_at <=> s.profiled_at);
-- Carried values that differ from the old table. Expected: 0.
SELECT COUNT(*) AS differing_rows
FROM LH_MAPS_META__profiling.column_conformance_profile AS s
JOIN LH_MAPS_META__profiling.column_profile AS t
    ON t.batch_id = s.batch_id AND t.file_id = s.file_id
    AND t.column_position = s.column_position AND t.profiled_at = s.profiled_at
WHERE t.type_invalid_count IS NOT NULL AND NOT (
    t.type_invalid_count <=> s.type_invalid_count
    AND t.semantic_type <=> s.semantic_type
    AND t.semantic_status <=> s.semantic_status
    AND t.semantic_rule_version <=> s.semantic_rule_version
    AND t.blank_count <=> s.blank_count
    AND t.standard_count <=> s.standard_count
    AND t.normalizable_count <=> s.normalizable_count
    AND t.invalid_count <=> s.invalid_count
);

-- ---------------------------------------------------------------- Step 4. Compatibility view
-- Returns the old column_conformance_profile shape from the unified table. The old
-- physical table stays as it is but is no longer updated after deployment.
-- Rows without conformance values (written before it existed) are left out.
CREATE OR REPLACE VIEW LH_MAPS_META__profiling.v_column_conformance_profile AS
SELECT
    batch_id, file_id, schema_id, column_position, column_name, inferred_data_type,
    total_count, type_invalid_count, semantic_type, semantic_status, semantic_rule_version,
    null_count, blank_count, standard_count, normalizable_count, invalid_count, profiled_at
FROM LH_MAPS_META__profiling.column_profile
WHERE type_invalid_count IS NOT NULL;
