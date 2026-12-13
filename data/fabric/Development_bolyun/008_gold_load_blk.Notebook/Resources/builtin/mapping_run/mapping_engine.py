"""Spark Transformation Engine: transform, validate and branch in one execution.

For each Target table (parents before children) the engine builds ONE DataFrame in which the
declared transforms and validations are columns, caches it in executor memory/disk, and then
branches it: passing rows (including WARNED ones) are stored in the Target's candidate Delta
table, blocking rows go to Quarantine. Gold is not written here; ``gold_load`` does that from the
candidate rows. TRANSFORM and TARGET_VALIDATE are logical stages of that single Spark execution
and are recorded as stage events only.

No plan string is evaluated as code. Operations come from ``mapping_registry``; plan arguments
reach Spark only as typed literals.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from itertools import chain
from typing import Any, Callable

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F

from . import mapping_config as config
from . import mapping_errors as errors
from . import mapping_registry as registry
from . import mapping_repository as repository
from . import mapping_plan as planning
from .mapping_plan import ExecutionPlan, TablePlan

_TRANSFORM_CODES = (errors.TYPE_CONVERSION_FAILED, errors.DATE_PARSE_FAILED,
                    errors.TIMESTAMP_PARSE_FAILED, errors.VALUE_MAP_UNMAPPED)


def _col(name: str) -> Any:
    return F.col("`" + name.replace("`", "``") + "`")


@dataclass
class TargetResult:
    table: str
    input_count: int = 0
    candidate_count: int = 0
    quarantine_count: int = 0
    warned_count: int = 0
    conversion_failed_count: int = 0  # rows with a transform error (TRANSFORM phase)
    validation_failed_count: int = 0  # rows with a blocking validation error (TARGET_VALIDATE phase)
    committed: bool = False

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


class TransformationEngine:
    """Applies one approved mapping plan: Source binding, plan validation, allow-listed transforms,
    multi-Target key/relationship handling, Target validation and candidate/quarantine branching.
    It does NOT decide whether the run may happen: authorization, Silver snapshot, schema and
    DQ gates, run ids and idempotency belong to ``MappingExecutionPipeline``.

    Transform failures and validation failures are separate phases with separate error codes,
    stage events (TRANSFORM / TARGET_VALIDATE) and per-Target counts.
    """

    def __init__(self, spark: Any, ctx: dict[str, str],
                 recorder: repository.RunRecorder, recheck_authorization: Callable[[], None]):
        self._spark = spark
        self._plan: ExecutionPlan | None = None
        self._ctx = ctx  # mapping_run_id, idempotency_key, file_id, batch_id, silver_snapshot_id
        self._rec = recorder
        self._recheck = recheck_authorization

    # ------------------------------------------------------------------ prepare (steps 6-8)
    def prepare(self, package: dict[str, Any], silver_columns: list[str], package_sha256: str) -> ExecutionPlan:
        """Bind Source columns, validate the whole plan and order Targets. Reads no data and
        writes nothing; raises ``PlanError`` listing every problem."""
        self._rec.event(config.STAGE_BIND, config.EVENT_STARTED)
        bound = planning.bind_source_columns(package, silver_columns)
        self._rec.event(config.STAGE_BIND, config.EVENT_SUCCEEDED, success_count=len(bound))
        self._rec.event(config.STAGE_PLAN_VALIDATE, config.EVENT_STARTED)
        self._plan = replace(planning.validate_plan(package, bound), package_sha256=package_sha256)
        self.preflight_candidate()
        self._rec.event(config.STAGE_PLAN_VALIDATE, config.EVENT_SUCCEEDED, success_count=len(self._plan.tables),
                        details={"load_order": list(self._plan.load_order)})
        return self._plan

    # ------------------------------------------------------------------ preflight
    def preflight_candidate(self) -> None:
        """Check, before any write, that the approved release can be stored as candidate rows.

        The release contract defines the Target columns and types; a Gold table is NOT required.
        An existing candidate table must hold the same types, and an existing Gold parent table is
        only checked for the key column that the foreign key check reads.
        """
        problems: list[dict[str, str]] = []
        reserved = {name.casefold() for name in config.CANDIDATE_METADATA_COLUMNS}
        for name in self._plan.load_order:
            table = self._plan.tables[name]
            for column in table.columns:
                if column.name.casefold() in reserved or column.name.startswith("__"):
                    problems.append({"code": errors.CANDIDATE_COLUMN_RESERVED,
                                     "detail": f"target column {name}.{column.name} is a reserved candidate column"})
            ident = config.gold_candidate_table_identifier(name)
            if self._spark.catalog.tableExists(ident):
                actual = column_types(self._spark, ident)
                for column in table.columns:
                    wanted = registry.spark_type_name(column.type)
                    if actual.get(column.name.casefold(), wanted) != wanted:
                        problems.append({"code": errors.CANDIDATE_TABLE_SCHEMA_MISMATCH,
                                         "detail": f"{ident}.{column.name} exists with a type other than {wanted}"})
            for fk in table.foreign_keys:
                parent = config.gold_target_table_identifier(fk.parent_table)
                if not self._spark.catalog.tableExists(parent):
                    continue
                wanted = registry.spark_type_name(next(
                    c.type for c in self._plan.tables[fk.parent_table].columns if c.name == fk.parent_column))
                if column_types(self._spark, parent).get(fk.parent_column.casefold()) != wanted:
                    problems.append({"code": errors.GOLD_TABLE_SCHEMA_MISMATCH,
                                     "detail": f"{parent}.{fk.parent_column} must exist with type {wanted}"})
        if problems:
            raise errors.PlanError(problems[0]["code"], f"{len(problems)} target table problem(s); first: "
                                   f"{problems[0]['detail']}", stage=config.STAGE_PLAN_VALIDATE,
                                   diagnostics=problems)

    # ------------------------------------------------------------------ input check for generated keys
    def check_record_ids(self, source: Any) -> None:
        """A release that generates keys derives them from the Silver record id, so every scoped row
        needs its own non-blank id. Checked before any candidate or Quarantine write."""
        if not any(generates_key(table) for table in self._plan.tables.values()):
            return
        record = _col(config.RECORD_ID_COLUMN)
        present = F.coalesce(record.rlike(r"\S"), F.lit(False))
        groups = source.groupBy(F.when(present, record).alias("record_id")).count()
        stats = groups.agg(
            F.coalesce(F.sum(F.when(F.col("record_id").isNull(), F.col("count"))), F.lit(0)).alias("missing"),
            F.count(F.when(F.col("record_id").isNotNull() & (F.col("count") > 1), 1)).alias("shared"),
        ).first()
        missing, shared = stats["missing"], stats["shared"]
        if missing or shared:
            raise errors.GateError(
                errors.SOURCE_RECORD_ID_INVALID,
                f"{missing} rows have a missing or blank record id; {shared} record ids are on several rows",
                stage=config.STAGE_BIND)

    # ------------------------------------------------------------------ run
    def run(self, source: Any, full_source: Any = None) -> list[TargetResult]:
        """``source`` is the scoped, cached Silver DataFrame. Returns one result per Target table."""
        results: list[TargetResult] = []
        for name in self._plan.load_order:
            results.append(self._process_target(source, self._plan.tables[name], full_source))
        return results

    def reconcile(self, results: list[TargetResult], input_count: int) -> None:
        self._rec.event(config.STAGE_RECONCILE, config.EVENT_STARTED, input_count=input_count)
        mismatches: list[str] = []
        run_id = self._ctx["mapping_run_id"]
        quarantine_by_target = (repository.count_run_by_target(self._spark, config.GOLD_QUARANTINE_TABLE, run_id)
                                if len(results) > 1 else None)
        for item in results:
            if item.input_count != input_count:
                mismatches.append(f"{item.table}: input count differs from Silver scope")
            if item.candidate_count + item.quarantine_count != item.input_count:
                mismatches.append(f"{item.table}: candidate + quarantine != input")
            candidate = repository.count_run(self._spark, config.gold_candidate_table_identifier(item.table),
                                             run_id, item.table)
            quarantine = (quarantine_by_target.get(item.table, 0) if quarantine_by_target is not None else
                          repository.count_run(self._spark, config.GOLD_QUARANTINE_TABLE, run_id, item.table))
            if candidate != item.candidate_count:
                mismatches.append(f"{item.table}: candidate rows {candidate} != {item.candidate_count}")
            if quarantine != item.quarantine_count:
                mismatches.append(f"{item.table}: quarantine rows {quarantine} != {item.quarantine_count}")
        if mismatches:
            self._rec.event(config.STAGE_RECONCILE, config.EVENT_FAILED, input_count=input_count,
                            error_code=errors.RECONCILIATION_FAILED, details={"mismatches": mismatches})
            raise errors.WriteError(errors.RECONCILIATION_FAILED, "; ".join(mismatches),
                                    stage=config.STAGE_RECONCILE)
        self._rec.event(config.STAGE_RECONCILE, config.EVENT_SUCCEEDED, input_count=input_count,
                        success_count=sum(r.candidate_count for r in results),
                        failure_count=sum(r.quarantine_count for r in results))

    # ------------------------------------------------------------------ per target
    def _process_target(self, source: Any, table: TablePlan, full_source: Any = None) -> TargetResult:
        details = {"target_table": table.name, "logical_stage": True, "same_spark_execution": True}
        self._rec.event(config.STAGE_TRANSFORM, config.EVENT_STARTED, details=details)
        frame = self._classify(source, table)
        frame.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            blocking = F.exists("__errors", lambda e: e["disposition"] == F.lit(config.DISPOSITION_QUARANTINED))
            row = frame.agg(
                F.count(F.lit(1)).alias("n"),
                F.sum(F.when(blocking, 1).otherwise(0)).alias("q"),
                F.sum(F.when(~blocking & (F.size("__errors") > 0), 1).otherwise(0)).alias("w"),
                F.sum(F.when(F.exists("__errors", lambda e: e["error_code"].isin(*_TRANSFORM_CODES)), 1)
                      .otherwise(0)).alias("t"),
                F.sum(F.when(F.exists("__errors", lambda e: (e["disposition"] == F.lit(config.DISPOSITION_QUARANTINED))
                                      & ~e["error_code"].isin(*_TRANSFORM_CODES)), 1).otherwise(0)).alias("v"),
            ).collect()[0]
            result = TargetResult(table=table.name, input_count=int(row["n"] or 0),
                                  quarantine_count=int(row["q"] or 0), warned_count=int(row["w"] or 0),
                                  conversion_failed_count=int(row["t"] or 0),
                                  validation_failed_count=int(row["v"] or 0))
            result.candidate_count = result.input_count - result.quarantine_count
            # Both completions describe the same Spark action and precede all data writes.
            self._rec.record_events(
                (config.STAGE_TRANSFORM, config.EVENT_SUCCEEDED, dict(
                    input_count=result.input_count, success_count=result.input_count - result.conversion_failed_count,
                    failure_count=result.conversion_failed_count, details=details)),
                (config.STAGE_TARGET_VALIDATE, config.EVENT_SUCCEEDED, dict(
                    input_count=result.input_count, success_count=result.input_count - result.validation_failed_count,
                    failure_count=result.validation_failed_count, details={
                        **details, "warned_rows": result.warned_count,
                        "quarantined_rows_total": result.quarantine_count})),
            )
            self._write_candidate(frame, table, blocking, result)
            self._write_quarantine(frame, table, blocking, source, result, full_source)
            result.committed = True
            return result
        finally:
            frame.unpersist()

    def _classify(self, source: Any, table: TablePlan) -> Any:
        """Add value columns, error flags and the per-row ``__errors`` array; no Spark action here."""
        frame = source
        issues: list[Any] = []

        def issue(condition: Any, rule_id: str, code: str, column: str, disposition: str) -> Any:
            return F.when(condition, F.struct(
                F.lit(rule_id).alias("rule_id"), F.lit(code).alias("error_code"),
                F.lit(column).alias("target_column"), F.lit(disposition).alias("disposition")))

        failed: dict[str, Any] = {}
        for mapping in table.mappings:
            spec = registry.TRANSFORMS[mapping.op]
            text = _col(mapping.silver_column).cast("string")
            value = spec.build(F, text, mapping.args)
            frame = frame.withColumn(f"__v_{mapping.target_column}", value)
            if spec.error_code:
                flag = text.isNotNull() & (F.trim(text) != F.lit("")) & value.isNull()
                frame = frame.withColumn(f"__e_{mapping.target_column}", flag)
                failed[mapping.target_column] = F.col(f"__e_{mapping.target_column}")
                issues.append(issue(F.col(f"__e_{mapping.target_column}"),
                                    f"{table.name}.{mapping.target_column}.{mapping.op}", spec.error_code,
                                    mapping.target_column, config.DISPOSITION_QUARANTINED))

        def ok(column: str) -> Any:  # the value was not lost to a failed conversion
            return ~failed[column] if column in failed else F.lit(True)

        explicit_not_null = {r.column for r in table.rules if r.rule == "not_null"
                             and r.on_fail == registry.ON_FAIL_QUARANTINE}
        for column in table.columns:
            if column.is_required and column.name not in explicit_not_null:
                issues.append(issue(F.col(f"__v_{column.name}").isNull() & ok(column.name),
                                    f"{table.name}.{column.name}.required", errors.REQUIRED_VALUE_MISSING,
                                    column.name, config.DISPOSITION_QUARANTINED))
        for rule in table.rules:
            spec = registry.VALIDATIONS[rule.rule]
            violation = spec.build(F, F.col(f"__v_{rule.column}"), rule.args) & ok(rule.column)
            disposition = (config.DISPOSITION_WARNED if rule.on_fail == registry.ON_FAIL_WARN
                           else config.DISPOSITION_QUARANTINED)
            issues.append(issue(violation, rule.rule_id, rule.error_code, rule.column, disposition))

        # Primary key uniqueness inside this batch: every row sharing a key is quarantined
        # (the only implemented on_duplicate_in_batch policy; no merge/survivor is guessed).
        keys = [F.col(f"__v_{c}") for c in table.pk]
        frame = frame.withColumn("__pk_dups", F.count(F.lit(1)).over(Window.partitionBy(*keys)))
        all_keys_present = F.lit(True)
        for key in keys:
            all_keys_present = all_keys_present & key.isNotNull()
        issues.append(issue(all_keys_present & (F.col("__pk_dups") > 1), f"{table.name}.pk_unique",
                            errors.PK_DUPLICATE_IN_BATCH, ",".join(table.pk), config.DISPOSITION_QUARANTINED))

        for fk in table.foreign_keys:
            parent_type = registry.spark_type_name(
                next(c.type for c in self._plan.tables[fk.parent_table].columns if c.name == fk.parent_column))
            tag = f"{fk.child_column}_{fk.parent_table}"
            parents = (self._parent_keys(fk, parent_type)
                       .select(F.col("__key").alias(f"__fkp_{tag}"), F.lit(True).alias(f"__fkx_{tag}"))
                       .distinct())
            child = F.col(f"__v_{fk.child_column}")
            frame = frame.join(parents, child == F.col(f"__fkp_{tag}"), "left")
            disposition = (config.DISPOSITION_WARNED if fk.on_fail == registry.ON_FAIL_WARN
                           else config.DISPOSITION_QUARANTINED)
            issues.append(issue(child.isNotNull() & F.col(f"__fkx_{tag}").isNull()
                                & ok(fk.child_column), fk.rule_id, errors.FK_UNRESOLVED,
                                fk.child_column, disposition))

        return frame.withColumn("__errors", F.filter(F.array(*issues), lambda e: e.isNotNull()))

    def _parent_keys(self, fk: Any, parent_type: str) -> Any:
        """Parent keys a child may reference: this run's passing parent rows (stored just before,
        parents come first in load order) plus rows already in Gold, if the Gold table exists."""
        keys = (self._spark.table(config.gold_candidate_table_identifier(fk.parent_table))
                .where((F.col("mapping_run_id") == self._ctx["mapping_run_id"])
                       & (F.col("target_table") == fk.parent_table))
                .select(_col(fk.parent_column).cast(parent_type).alias("__key")))
        gold = config.gold_target_table_identifier(fk.parent_table)
        if self._spark.catalog.tableExists(gold):
            keys = keys.unionByName(
                self._spark.table(gold).select(_col(fk.parent_column).cast(parent_type).alias("__key")))
        return keys

    # ------------------------------------------------------------------ writes
    def _guarded(self, stage: str, code: str, table: str, fn: Callable[[], None], **counts: int) -> None:
        guarded_write(self._rec, stage, code, table, fn, **counts)

    def _write_candidate(self, frame: Any, table: TablePlan, blocking: Any, result: TargetResult) -> None:
        ctx = self._ctx
        mapped = {m.target_column for m in table.mappings}
        values = [(F.col(f"__v_{c.name}") if c.name in mapped else F.lit(None))
                  .cast(registry.spark_type_name(c.type)).alias(c.name) for c in table.columns]
        metadata = {
            "mapping_run_id": F.lit(ctx["mapping_run_id"]), "idempotency_key": F.lit(ctx["idempotency_key"]),
            "target_table": F.lit(table.name), "source_record_id": _col(config.RECORD_ID_COLUMN),
            "disposition": F.when(F.size("__errors") > 0, F.lit(config.DISPOSITION_WARNED))
            .otherwise(F.lit(config.CANDIDATE_PASSED)),
            "mapping_release_id": F.lit(self._plan.mapping_release_id),
            "target_model_revision": F.lit(self._plan.target_model_revision),
            "package_sha256": F.lit(self._plan.package_sha256), "file_id": F.lit(ctx["file_id"]),
            "batch_id": F.lit(ctx["batch_id"]), "silver_snapshot_id": F.lit(ctx["silver_snapshot_id"]),
            "created_at": F.current_timestamp(),
        }
        ident = config.gold_candidate_table_identifier(table.name)
        columns = [(name, "timestamp" if name == "created_at" else "string", True)
                   for name in config.CANDIDATE_METADATA_COLUMNS]
        columns += [(c.name, registry.spark_type_name(c.type), True) for c in table.columns]

        def write() -> None:
            self._recheck()  # approval may have been revoked since the gate
            # Also for zero rows: the table must exist for child FK checks and reconciliation.
            repository.ensure_table(self._spark, ident, columns)
            if not result.candidate_count:
                return
            rows = frame.where(~blocking).select(
                *[metadata[name].alias(name) for name in config.CANDIDATE_METADATA_COLUMNS], *values)
            # Columns kept from an earlier release are written as NULL.
            present = {name.casefold() for name in rows.columns}
            extra = [F.lit(None).cast(field.dataType).alias(field.name)
                     for field in self._spark.table(ident).schema.fields if field.name.casefold() not in present]
            repository.insert_missing(self._spark, rows.select("*", *extra), ident,
                                      ("mapping_run_id", "target_table", "source_record_id"),
                                      scope={"mapping_run_id": ctx["mapping_run_id"], "target_table": table.name})

        self._guarded(config.STAGE_CANDIDATE_WRITE, errors.CANDIDATE_WRITE_FAILED, table.name, write,
                      input_count=result.candidate_count, success_count=result.candidate_count)

    def _write_quarantine(self, frame: Any, table: TablePlan, blocking: Any, source: Any,
                          result: TargetResult, full_source: Any = None) -> None:
        ctx = self._ctx
        business = [c for c in source.columns if not c.startswith(config.SYSTEM_COLUMN_PREFIX)]
        record = _col(config.RECORD_ID_COLUMN)
        failed = frame.where(blocking)
        source_json = F.to_json(F.struct(*[_col(c) for c in business]))
        if result.quarantine_count and full_source is not None and source.columns != full_source.columns:
            # Re-read additional columns only for a run with rejected rows. Preserve the original quarantine payload.
            complete = [c for c in full_source.columns if not c.startswith(config.SYSTEM_COLUMN_PREFIX)]
            payload = full_source.select(record, F.to_json(F.struct(*[_col(c) for c in complete])).alias("__quarantine_source_json"))
            failed = failed.join(payload, config.RECORD_ID_COLUMN, "inner")
            source_json = F.col("__quarantine_source_json")
        codes = F.transform(F.filter("__errors", lambda e: e["disposition"] == F.lit(config.DISPOSITION_QUARANTINED)),
                            lambda e: e["error_code"])
        quarantine = failed.select(
            F.lit(ctx["mapping_run_id"]).alias("mapping_run_id"), F.lit(ctx["idempotency_key"]).alias("idempotency_key"),
            F.lit(self._plan.mapping_release_id).alias("mapping_release_id"),
            F.lit(self._plan.target_model_revision).alias("target_model_revision"),
            F.lit(ctx["file_id"]).alias("file_id"), F.lit(ctx["batch_id"]).alias("batch_id"),
            F.lit(ctx["silver_snapshot_id"]).alias("silver_snapshot_id"), record.alias("source_record_id"),
            F.lit(table.name).alias("target_table"), codes.alias("error_codes"),
            source_json.alias("source_row_json"),
            F.lit(config.DISPOSITION_QUARANTINED).alias("disposition"), F.current_timestamp().alias("created_at"))
        messages = F.create_map(*chain.from_iterable(
            (F.lit(code), F.lit(text)) for code, text in errors.ROW_ERROR_DETAIL.items()))
        issues = frame.where(F.size("__errors") > 0).select(
            F.lit(ctx["mapping_run_id"]).alias("mapping_run_id"), F.lit(ctx["idempotency_key"]).alias("idempotency_key"),
            record.alias("source_record_id"), F.explode("__errors").alias("e")).select(
            "mapping_run_id", "idempotency_key", "source_record_id",
            F.when(F.col("e.error_code").isin(*_TRANSFORM_CODES), F.lit(config.STAGE_TRANSFORM))
            .otherwise(F.lit(config.STAGE_TARGET_VALIDATE)).alias("stage_name"),
            F.lit(table.name).alias("target_table"), F.col("e.target_column").alias("target_column"),
            F.col("e.rule_id").alias("rule_id"), F.col("e.error_code").alias("error_code"),
            messages[F.col("e.error_code")].alias("error_detail"), F.col("e.disposition").alias("disposition"),
            F.current_timestamp().alias("created_at"))

        def write() -> None:
            # Use the counts already computed from the persisted classified frame.
            # Preserve first-use table creation and all nonempty or warning-only writes.
            scope = {"mapping_run_id": ctx["mapping_run_id"], "target_table": table.name}
            if result.quarantine_count or not self._spark.catalog.tableExists(config.GOLD_QUARANTINE_TABLE):
                repository.insert_missing(self._spark, quarantine, config.GOLD_QUARANTINE_TABLE,
                                          ("mapping_run_id", "target_table", "source_record_id"), scope=scope)
            if (result.quarantine_count or result.warned_count
                    or not self._spark.catalog.tableExists(config.MAPPING_ROW_ISSUE_TABLE)):
                repository.insert_missing(self._spark, issues, config.MAPPING_ROW_ISSUE_TABLE,
                                          ("mapping_run_id", "target_table", "source_record_id", "rule_id"), scope=scope)

        self._guarded(config.STAGE_QUARANTINE_WRITE, errors.QUARANTINE_WRITE_FAILED, table.name, write,
                      input_count=result.quarantine_count, success_count=result.quarantine_count)


def guarded_write(recorder: Any, stage: str, code: str, table: str, fn: Callable[[], None],
                  **counts: int) -> None:
    """Run one table write between STARTED and SUCCEEDED/FAILED stage events; errors stay value-free."""
    details = {"target_table": table}
    recorder.event(stage, config.EVENT_STARTED, details=details, input_count=counts.get("input_count"))
    try:
        fn()
    except errors.MappingError as exc:
        recorder.event(stage, config.EVENT_FAILED, error_code=exc.code, error_detail=exc.detail, details=details)
        raise
    except Exception as exc:
        recorder.event(stage, config.EVENT_FAILED, error_code=code,
                       error_detail=f"{type(exc).__name__} while writing {table}", details=details)
        raise errors.WriteError(code, f"{type(exc).__name__} while writing {table}", stage=stage) from exc
    recorder.event(stage, config.EVENT_SUCCEEDED, details=details, input_count=counts.get("input_count"),
                   success_count=counts.get("success_count"), failure_count=counts.get("failure_count"))


def generates_key(table: TablePlan) -> bool:
    return any(m.op == registry.GENERATE_KEY for m in table.mappings)


def column_types(spark: Any, table: str) -> dict[str, str]:
    return {f.name.casefold(): f.dataType.simpleString() for f in spark.table(table).schema.fields}
