# Development Technical DQ

## Scope and flow

`technical_dq` (Dev: `005_dq_run_blk`) runs as the `Technical_DQ` activity of `PL_BRONZE` after `003_data_type_inference`. It processes one `file_id + batch_id` from the matching Bronze file table after Schema Management and Type Inference. It uses Schema Definition for the physical business columns and successful Type Inference results for type-specific checks. Profiling is not required. AI mapping is outside this notebook and is not wired as a dependent activity.

```text
Bronze file table + Schema Definition + Type Inference
    → select technical rules
    → normalize line endings and boundary whitespace
    → validate inferred formats and flag technical anomalies
    → validate row counts (005_dq_run_blk: on a cached evaluation; technical_dq: on a staging table)
    → publish candidate_file_{file_id without hyphens} (LH_MAPS_SILVER__candidate)
    → write DQ run history

(separate, human-run) 006_silver_load_blk
    → read candidate → validate → publish LH_MAPS_SILVER__dbo.silver_file_{file_id}
```

Every parseable, non-empty logical row remains in the candidate table. **DQ never creates or updates Silver**; the separate `006_silver_load_blk` notebook promotes candidate rows to Silver (see `docs/silver-load.html`). Technical findings are attached to the row in `__maps_dq_warning_codes` as a JSON array text of rule IDs (for example `["DQ_REPLACEMENT_CHARACTER"]`, `[]` when clean). The column is a string because Fabric Delta tables do not support ARRAY columns; per-rule counts are still aggregated from a transient array before the column is converted. Values are not cast to inferred types. The DQ run ID is attached as `__maps_dq_run_id`. All DQ-added columns use a reserved `__maps_dq_` prefix; input data using that prefix fails preflight to avoid overwriting source values.

All-empty rows are excluded and counted. There is no parse Quarantine: a CSV that Spark cannot parse fails the whole Bronze load (`FAILFAST`) and never reaches DQ, so DQ has no parse-failure rows to isolate and writes no `dq_parse_quarantine_*` table. If a Bronze table ever exposes `__maps_corrupt_record` or Spark's `_corrupt_record`, DQ refuses the input at `DQ_INPUT_VALIDATION` (recorded as a FAILED run in `dq_run_history`) instead of publishing those rows as valid. The runtime checks:

```text
Bronze scoped rows = candidate rows + excluded all-empty rows
```

In the deployed `technical_dq`, candidate rows are first written to a staging table in `LH_MAPS_SILVER__candidate` and row counts are checked before the final candidate table is replaced. `005_dq_run_blk` writes no staging table: it caches the evaluated rows and publishes both outputs from that cache (see [dq-cache-publish.md](dq-cache-publish.md)). The `candidate` schema is created with `CREATE SCHEMA IF NOT EXISTS` if missing. A successful run records `publish_status = CANDIDATE_PUBLISHED` in `dq_run_history`. There is no version column; the per-file candidate table holds the latest published result.

## Rule catalogs

Source of truth is under `src/data_pipeline/dq/rules/`; Fabric resources mirror the same files under `005_dq_run.Notebook/Resources/builtin/dq/rules/`.

### Technical DQ catalog

`technical_dq_rule_def.csv` uses the agreed minimum fields:

| Field | Meaning |
|---|---|
| `rule_set_version` | Version of the complete active technical rule set |
| `rule_id`, `rule_name` | Stable rule key and readable name |
| `rule_type`, `dq_dimension` | Technical classification and quality dimension |
| `target_selector_json` | `ALL_SCHEMA_COLUMNS` or supported inferred type selection |
| `rule_parameters_json` | Rule parameters as JSON |
| `severity`, `disposition` | Independent severity and handling fields; initial rules are `WARN` + `FLAG` |
| `cleansing_rule_id` | Optional linked cleansing rule |
| `description` | Rule intent and limits |

Besides the semantic format rules below, checks are inferred-type format conformance, Unicode replacement character, and unexpected control character. Format checks run only where Type Inference status is `SUCCESS` and the inferred type is one of the supported types. Unknown or mixed columns are preserved without format judgement. Spark worker callables are built as nested functions and serialized by value, so executors do not need to import the driver's Built-in Resource package.

### Semantic format rules

Applied only to columns whose Type Inference result is `CONFIRMED`, joined by `column_position` (name and `schema_id` must match, otherwise the run fails). Each runs: check the raw Bronze value, cleanse the rows that failed, recheck with the same rule.

| Rule | Standard format | Cleansing for failed rows |
|---|---|---|
| `DQ_SEMANTIC_EMAIL_FORMAT` | account of letters, digits, `_ + -` and single inner dots; one `@`; two or more domain labels, last one 2+ letters | boundary trim only |
| `DQ_SEMANTIC_PHONE_FORMAT` | `000-0000-0000` | 11 ASCII digits, optionally separated by space, tab, dot or hyphen |
| `DQ_SEMANTIC_BIRTH_DATE` | `YYYY-MM-DD` and an existing calendar date | `yyyy-M-d`, `yyyy/M/d`, `yyyy.M.d`, `yyyyMMdd` that name an existing date |

- NULL and blank values are not format failures. This module has no required-value rule.
- A value is replaced only when its recheck passes. Rows that still fail keep the technically cleansed value, get the rule ID in `__maps_dq_warning_codes`, and are recorded as `FAIL`. They stay in candidate (`WARN` + `FLAG`): no quarantine or Silver exclusion.
- A `PHONE` column is exempt from `DQ_INFERRED_TYPE_FORMAT`, because the standard format has hyphens.
- Per-column evaluated, initial pass/fail, cleansed pass and final fail counts: `COLUMN` rows of `LH_MAPS_META__dbo.dq_check_result` in `005_dq_run_blk` (see [dq-check-result.md](dq-check-result.md)); `LH_MAPS_META__dbo.dq_semantic_result` in the deployed `technical_dq`.
- `LH_MAPS_META__dbo.dq_semantic_detail`: one row per record and column that failed the initial check: `record_id`, rule and version, initial result, applied cleansing rule IDs, recheck and final result. No values are stored; originals are in Bronze (join on `__maps_meta_record_id`), final values in candidate.

### Cleansing catalog

`technical_cleansing_rule_def.csv` has `cleansing_set_version`, `cleansing_rule_id`, `rule_name`, `target_selector_json`, `rule_parameters_json`, and `description`. Initial deterministic operations normalize CRLF and CR to LF, then trim defined Unicode whitespace at value boundaries. Internal spaces and line feeds are retained. Cleansing runs in the DQ Notebook module and is not a separate Notebook.

`005_dq_run_blk` aggregates rule results and the semantic column counts in `LH_MAPS_META__dbo.dq_check_result`, one commit per attempt before candidate is published; the deployed `technical_dq` still writes rule results to `LH_MAPS_META__dbo.dq_rule_result`. Either table is created even when no rule fires. The compact `LH_MAPS_META__dbo.dq_run_history` is one row per DQ attempt and stores the agreed P0 identifiers, rule and cleansing versions, status, timestamps, failure stage, error code, and publish status. Counts are kept out of run history.

## Retry behavior

`dq_run_id` is deterministic for the source batch, file, technical rule set version, cleansing set version, semantic format rule version and the applied semantic targets (position, name, type, rule). A column that gains, loses or changes its confirmed semantic type therefore starts a new logical run. A rerun of a failed attempt reuses the ID and increments `attempt_no`.

The candidate table is reused only when it still holds this run: the table exists, contains no other `__maps_dq_run_id`, and the latest successful publication of the file in `dq_run_history` is this ID. After A → B → A, run A executes again. `pipeline_run_id` identifies the parent Fabric pipeline run.

## Current integration limits

- Parse-failure policy: the Bronze loader reads CSV with `FAILFAST` and validates every file with a full parse before any Bronze table is written, so a malformed file stops the whole batch with a notebook error. The pipeline runs Schema Management, Type Inference and DQ only after Bronze `Succeeded`, so DQ never starts and writes no `dq_run_history` row for a Bronze failure. A Bronze failure is visible only in the Fabric pipeline/notebook run; `dq_run_history` records only DQ attempts that actually ran.
- Preserving malformed rows (PERMISSIVE Bronze plus a parse Quarantine) is not implemented. If that policy is adopted later, Bronze must persist the failed rows and DQ must implement the Quarantine path together; until then DQ rejects corrupt-record columns.
- Row warnings are carried in candidate (and in Silver after `silver_load`). Bronze tables written without `__maps_meta_record_id` get a NULL `record_id` in the semantic detail table.
- The notebook prints counts only. Engine exceptions re-raised by Spark are not rewritten.
- The test pipeline runs DQ after Type Inference. This is a dev validation flow; it does not change the deployment baseline under `Data_Pipeline_Validation`.
- Silver has no historical version column. Reprocessing with unchanged rule and cleansing versions is treated as retry/idempotent reuse.
- `Data_Pipeline_Validation/technical_dq` and `005_dq_run_blk` carry the same code; both publish candidate tables.

## Local validation

```bash
python -m unittest tests/test_technical_dq_rules.py tests/test_notebook_builtin_resource_sync.py
```

Spark/Delta writes and Fabric Notebook execution require the Fabric runtime and were not exercised by the local pure-Python tests.
