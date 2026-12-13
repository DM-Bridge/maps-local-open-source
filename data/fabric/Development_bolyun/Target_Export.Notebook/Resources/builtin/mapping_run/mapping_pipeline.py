"""MappingExecutionPipeline: run control for one mapping request.

Responsibilities (control, not data transformation): request validation, idempotency and attempt
ids, run history and stage events, the execution gates (authorization, Silver snapshot, Source
schema, DQ), release package loading, reading the exact Silver snapshot, and final status.
Everything that applies the approved plan to data belongs to ``TransformationEngine``.

Steps 2-7 finish before any candidate write; a failure there records the attempt and raises.
A mapping run ends at stored candidate and Quarantine rows; ``gold_load.GoldLoadPipeline`` loads
Gold in a separate run.
"""

from __future__ import annotations

import json
from contextlib import contextmanager
from typing import Any, Iterator, Optional

from pyspark import StorageLevel
from pyspark.sql import functions as F

from . import mapping_config as config
from . import mapping_errors as errors
from . import mapping_gates as gates
from . import mapping_plan as planning
from . import mapping_registry as registry
from . import mapping_repository as repository
from .mapping_catalog import (
    FabricDqCatalog, FabricSchemaCatalog, FabricSilverSnapshotCatalog, FabricTypeProfileCatalog,
    SparkTextPackageReader, read_snapshot,
)
from .mapping_contracts import (
    AuthorizationProvider, DqCatalog, ExecutionRequest, ReleaseAuthorization, ReleasePackageReader,
    SchemaCatalog, SilverSnapshot, SilverSnapshotCatalog, SourceSchema, TypeProfileCatalog,
)
from .mapping_engine import TransformationEngine
from .silver_binding import bound_join
from .source_join import release_sources

# How the plan's type-profile fingerprint is used.
#  CURRENT_MATCH    (default) strict gate: the file's CURRENT type inference must produce the same
#                   fingerprint, otherwise the run stops (fail closed).
#  PROVENANCE_ONLY  never blocks; the plan's fingerprint and the comparison result are recorded.
# Neither mode proves what the AI saw: ``file_type_inference`` is updated in place and no
# immutable snapshot of it exists, so a match only says "the profile now equals the fingerprint
# the plan carries". The plan's fingerprint is never replaced by the latest profile.
TYPE_PROFILE_CURRENT_MATCH = "CURRENT_MATCH"
TYPE_PROFILE_PROVENANCE_ONLY = "PROVENANCE_ONLY"

# Settings the engine's NULL-on-failure conversion semantics rely on; applied per run and restored.
_REQUIRED_CONF = {
    "spark.sql.ansi.enabled": "false",
    "spark.sql.legacy.timeParserPolicy": "CORRECTED",
}


@contextmanager
def _scoped_conf(spark: Any) -> Iterator[None]:
    previous: dict[str, Optional[str]] = {}
    for key, value in _REQUIRED_CONF.items():
        try:
            previous[key] = spark.conf.get(key)
        except Exception:
            previous[key] = None
        spark.conf.set(key, value)
    try:
        yield
    finally:
        for key, old in previous.items():
            if old is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, old)


class MappingExecutionPipeline:
    def __init__(
        self,
        spark: Any,
        *,
        authorization_provider: AuthorizationProvider,
        snapshot_catalog: Optional[SilverSnapshotCatalog] = None,
        schema_catalog: Optional[SchemaCatalog] = None,
        dq_catalog: Optional[DqCatalog] = None,
        type_profile_catalog: Optional[TypeProfileCatalog] = None,
        type_profile_gate: str = TYPE_PROFILE_CURRENT_MATCH,
        package_reader: Optional[ReleasePackageReader] = None,
        project_silver_columns: bool = False,
    ):
        self._spark = spark
        self._provider = authorization_provider
        self._snapshots = snapshot_catalog or FabricSilverSnapshotCatalog(spark)
        self._schemas = schema_catalog or FabricSchemaCatalog(spark)
        self._dq = dq_catalog or FabricDqCatalog(spark)
        self._types = type_profile_catalog or FabricTypeProfileCatalog(spark)
        if type_profile_gate not in (TYPE_PROFILE_CURRENT_MATCH, TYPE_PROFILE_PROVENANCE_ONLY):
            raise ValueError("unknown type_profile_gate")
        self._type_gate = type_profile_gate
        self._reader = package_reader or SparkTextPackageReader(spark)
        self._project_silver_columns = project_silver_columns

    # ------------------------------------------------------------------ public
    def run(self, request_payload: Any, *, pipeline_run_id: str = "") -> dict[str, Any]:
        """Execute one request. Returns a summary, or records the failure and re-raises."""
        spark = self._spark
        request = ExecutionRequest.from_mapping(request_payload)  # nothing is recorded for a malformed request
        attempt_no, completed = self._prepare_attempt(request)
        if completed is not None:
            details = json.loads(completed.get("details_json") or "{}")
            return {"status": "ALREADY_COMPLETED", "mapping_run_id": completed["mapping_run_id"],
                    "attempt_no": completed["attempt_no"], "result_status": completed["status"],
                    "input_count": completed["input_count"],
                    "candidate_write_count": details.get("candidate_write_count"),
                    "quarantine_count": completed["quarantine_count"],
                    **({"join": details["join"]} if "join" in details else {})}

        run = self._new_run(request, attempt_no, pipeline_run_id)
        recorder = repository.RunRecorder(spark, run)
        recorder.save_run()
        recorder.record_events(
            (config.STAGE_INTAKE, config.EVENT_STARTED, {}),
            (config.STAGE_INTAKE, config.EVENT_SUCCEEDED, {"details": {
                "execution_mode": self._provider.mode, "registry": registry.describe_registry()}}),
        )
        if self._provider.mode == config.EXECUTION_MODE_DEV_FIXTURE:
            print("[MAPPING_RUN] *** DEV_FIXTURE MODE: approval is a fixed fake response; not valid for production ***")

        current = {"stage": config.STAGE_GATE}
        try:
            with _scoped_conf(spark):
                return self._execute(request, recorder, lambda name: current.__setitem__("stage", name))
        except errors.MappingError as exc:
            self._record_failure(recorder, exc.stage or current["stage"], exc.code, exc.detail, exc.diagnostics)
            raise
        except Exception as exc:  # never leak values: only the exception type is recorded
            wrapped = errors.WriteError(errors.UNEXPECTED_ERROR, type(exc).__name__)
            self._record_failure(recorder, current["stage"], wrapped.code, wrapped.detail, [])
            raise wrapped from exc

    # ------------------------------------------------------------------ step 1
    def _prepare_attempt(self, request: ExecutionRequest) -> tuple[int, Optional[dict[str, Any]]]:
        """Idempotency: a key reused with other content is rejected; a completed key is returned, not re-run."""
        attempts = repository.prior_attempts(self._spark, request.idempotency_key)
        if any(item["request_fingerprint"] != request.fingerprint() for item in attempts):
            raise errors.GateError(errors.IDEMPOTENCY_KEY_CONFLICT,
                                   "idempotency_key was already used with different request content",
                                   stage=config.STAGE_INTAKE)
        completed = [item for item in attempts if item["status"] in config.COMPLETED_STATUSES]
        if completed:
            return max(i["attempt_no"] for i in attempts), max(completed, key=lambda i: i["attempt_no"])
        return max((i["attempt_no"] for i in attempts), default=0) + 1, None

    def _new_run(self, request: ExecutionRequest, attempt_no: int, pipeline_run_id: str) -> dict[str, Any]:
        return {
            "mapping_run_id": repository.run_id_for(request.idempotency_key, attempt_no),
            "idempotency_key": request.idempotency_key, "request_fingerprint": request.fingerprint(),
            "attempt_no": attempt_no, "pipeline_run_id": pipeline_run_id or None,
            "file_id": request.file_id, "batch_id": request.batch_id,
            "silver_snapshot_id": request.silver_snapshot_id,
            "source_schema_id": request.source_schema_id,
            "source_schema_revision": request.source_schema_revision,
            "source_schema_sha256": request.source_schema_sha256,
            "dq_run_id": request.dq_run_id, "dq_rule_revision": request.dq_rule_revision,
            "mapping_release_id": request.mapping_release_id, "mapping_revision": request.mapping_revision,
            "target_model_id": request.target_model_id, "target_model_revision": request.target_model_revision,
            "package_sha256": None, "type_inference_run_id": None, "type_profile_sha256": None,
            "type_profile_check": None,
            "authorization_ref": None, "execution_mode": self._provider.mode,
            "engine_version": config.ENGINE_VERSION,
            "transform_registry_version": config.TRANSFORM_REGISTRY_VERSION,
            "status": config.STATUS_RUNNING,
            "input_count": None, "gold_write_count": None, "quarantine_count": None,
            "started_at": repository.utc_now(), "finished_at": None,
            "failure_stage": None, "error_code": None, "error_detail": None,
            "silver_delta_version": None, "details_json": None,
        }

    # ------------------------------------------------------------------ steps 2-12
    def _execute(self, request: ExecutionRequest, recorder: repository.RunRecorder, mark) -> dict[str, Any]:
        spark = self._spark
        # Steps 2-4: gates
        mark(config.STAGE_GATE)
        recorder.event(config.STAGE_GATE, config.EVENT_STARTED)
        authorization = self._fetch_authorization(request)
        gates.check_authorization(request, authorization)
        snapshot = gates.check_snapshot_schema_and_dq(request, self._snapshots, self._schemas, self._dq)
        recorder.update(authorization_ref=authorization.authorization_ref,
                        silver_delta_version=snapshot.delta_version)
        recorder.event(config.STAGE_GATE, config.EVENT_SUCCEEDED, details={
            "gates": ["AUTHORIZATION", "SILVER_SNAPSHOT_PUBLISHED", "SOURCE_SCHEMA_HASH", "DQ_SUCCESS"],
            "silver_delta_version": snapshot.delta_version})

        # Step 5: immutable package
        mark(config.STAGE_LOAD_RELEASE)
        recorder.event(config.STAGE_LOAD_RELEASE, config.EVENT_STARTED)
        try:
            text = self._reader.read_text(authorization.package_uri)
        except errors.MappingError:
            raise
        except Exception as exc:
            raise errors.GateError(errors.RELEASE_PACKAGE_UNREADABLE,
                                   f"package read failed: {type(exc).__name__}",
                                   stage=config.STAGE_LOAD_RELEASE) from exc
        package = planning.load_package(text, authorization.package_sha256)
        planning.check_package_references(package, request)
        join_release = release_sources(package, request)
        self._check_type_inference(request, package, snapshot, recorder, authorization.package_sha256)
        recorder.event(config.STAGE_LOAD_RELEASE, config.EVENT_SUCCEEDED,
                       details={"package_sha256": authorization.package_sha256})

        # The exact Silver data the snapshot points at (Delta time travel); never "the current table".
        mark(config.STAGE_BIND)
        join_metrics = None
        def recheck():
            self._recheck(request, authorization)
            if join_metrics is not None:
                verify_join()

        if join_release is None:
            frame = read_snapshot(spark, snapshot)
            self._check_schema_drift(frame.columns, self._schemas.get_schema(request.file_id))
            source = frame.filter((F.col(config.FILE_ID_COLUMN) == request.file_id)
                                  & (F.col(config.BATCH_ID_COLUMN) == request.batch_id))
        else:
            source, join_metrics, verify_join = bound_join(spark, self._types, *join_release)
            frame = source
            recorder.event(config.STAGE_BIND, config.EVENT_SUCCEEDED, details={"join": join_metrics})

        engine = TransformationEngine(
            spark,
            {"mapping_run_id": recorder.run["mapping_run_id"], "idempotency_key": request.idempotency_key,
             "file_id": request.file_id, "batch_id": request.batch_id,
             "silver_snapshot_id": request.silver_snapshot_id},
            recorder, recheck,
        )
        # Steps 6-8: bind, validate, order (no data is read yet)
        mark(config.STAGE_PLAN_VALIDATE)
        plan = engine.prepare(package, list(frame.columns), authorization.package_sha256)
        full_source = None
        if self._project_silver_columns:
            required = {link.silver_column for table in plan.tables.values() for link in table.mappings}
            required.update({config.FILE_ID_COLUMN, config.BATCH_ID_COLUMN, config.DQ_RUN_ID_COLUMN, config.RECORD_ID_COLUMN})
            full_source = source
            source = source.select(*(F.col(f"`{name.replace('`', '``')}`") for name in source.columns if name in required))

        # Steps 9-11: read the scoped snapshot once, then the engine transforms/validates/writes per Target
        source.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            input_count = self._check_input(source, snapshot) if join_metrics is None else source.count()
            if join_metrics is not None and input_count != join_metrics["joined_rows"]:
                raise errors.GateError(errors.SOURCE_JOIN_CARDINALITY, "JOIN counts differ from the bound input",
                                       stage=config.STAGE_BIND)
            recorder.update(input_count=input_count)
            engine.check_record_ids(source)
            mark(config.STAGE_TRANSFORM)
            results = engine.run(source, full_source) if full_source is not None else engine.run(source)
            mark(config.STAGE_RECONCILE)
            engine.reconcile(results, input_count)  # step 12
        finally:
            source.unpersist()

        candidate_total = sum(r.candidate_count for r in results)
        quarantine_total = sum(r.quarantine_count for r in results)
        status = (config.STATUS_CANDIDATE_READY_WITH_QUARANTINE if quarantine_total
                  else config.STATUS_CANDIDATE_READY)
        # Set only after candidate and Quarantine rows are stored and reconciled. Gold is not loaded
        # here, so gold_write_count stays NULL; the Gold load has its own history table.
        recorder.update(
            status=status, quarantine_count=quarantine_total, finished_at=repository.utc_now(),
            details_json=json.dumps({"targets": [r.as_dict() for r in results],
                                     "candidate_write_count": candidate_total,
                                     **({"join": join_metrics} if join_metrics is not None else {}),
                                     "input_reproducible": True}, sort_keys=True))
        return {"status": status, "mapping_run_id": recorder.run["mapping_run_id"],
                "attempt_no": recorder.run["attempt_no"], "execution_mode": self._provider.mode,
                "silver_snapshot_id": request.silver_snapshot_id, "silver_delta_version": snapshot.delta_version,
                "input_count": input_count, "candidate_write_count": candidate_total,
                "quarantine_count": quarantine_total, "targets": [r.as_dict() for r in results],
                **({"join": join_metrics} if join_metrics is not None else {})}

    # ------------------------------------------------------------------ helpers
    def _check_schema_drift(self, silver_columns: list[str], schema: Optional[SourceSchema]) -> None:
        """Silver's business columns must be exactly the registered schema's columns, in order."""
        business = [c for c in silver_columns if not c.startswith(config.SYSTEM_COLUMN_PREFIX)]
        if schema is None or [c.casefold() for c in business] != [c.casefold() for c in schema.column_names]:
            raise errors.GateError(errors.SOURCE_SCHEMA_MISMATCH,
                                   "Silver business columns differ from the registered Source schema",
                                   stage=config.STAGE_BIND)

    def _check_type_inference(self, request: ExecutionRequest, package: dict[str, Any],
                              snapshot: SilverSnapshot, recorder: repository.RunRecorder,
                              package_sha256: str) -> None:
        """Compare the plan's type-profile fingerprint with the file's CURRENT inference.

        LIMIT (do not read this as reproduction of the AI input): the inference table is mutable
        and has no run id, so this checks "current profile == fingerprint carried by the plan". It
        cannot show the AI actually read that profile, nor recover the profile as it was then.
        In CURRENT_MATCH mode a mismatch or a missing profile stops the run; the latest profile is
        never silently substituted. In PROVENANCE_ONLY mode the result is only recorded.
        """
        run_id, plan_hash = planning.type_inference_ref(package)
        current = self._types.get_profile_sha256(request.file_id, request.batch_id, snapshot.schema_id)
        if current is None:
            outcome = "UNAVAILABLE"
        else:
            outcome = "MATCH" if current == plan_hash else "MISMATCH"
        enforced = self._type_gate == TYPE_PROFILE_CURRENT_MATCH
        accepted = outcome == "MATCH" or not enforced
        recorder.update(type_inference_run_id=run_id, type_profile_sha256=plan_hash,
                        type_profile_check=outcome if enforced else f"{outcome}_NOT_ENFORCED",
                        **({"package_sha256": package_sha256} if accepted else {}))
        if not accepted:
            if outcome == "UNAVAILABLE":
                raise errors.GateError(errors.TYPE_INFERENCE_UNAVAILABLE,
                                       "no type inference results exist to compare with the plan's fingerprint",
                                       stage=config.STAGE_LOAD_RELEASE)
            raise errors.GateError(errors.TYPE_INFERENCE_CHANGED,
                                   "current type inference differs from the fingerprint carried by the plan; "
                                   "the mapping plan needs re-review", stage=config.STAGE_LOAD_RELEASE)

    def _check_input(self, source: Any, snapshot: SilverSnapshot) -> int:
        """Row count must match the publication; rows must come only from the snapshot's DQ run."""
        has_dq = config.DQ_RUN_ID_COLUMN in source.columns
        if has_dq:
            stats = source.agg(
                F.count("*").alias("row_count"),
                F.count(F.when(~F.col(config.DQ_RUN_ID_COLUMN).eqNullSafe(snapshot.dq_run_id), 1)).alias("dq_mismatch"),
            ).first()
            count, mismatch = int(stats["row_count"]), int(stats["dq_mismatch"])
        else:
            count, mismatch = source.count(), 0
        if snapshot.row_count is not None and count != snapshot.row_count:
            raise errors.GateError(errors.SILVER_SNAPSHOT_MISMATCH,
                                   "snapshot row count differs from the published row count",
                                   stage=config.STAGE_BIND)
        if mismatch:
            raise errors.GateError(errors.DQ_VERSION_MISMATCH,
                                   "snapshot rows carry a DQ run id other than the recorded one",
                                   stage=config.STAGE_BIND)
        return count

    def _fetch_authorization(self, request: ExecutionRequest) -> ReleaseAuthorization:
        return gates.fetch_authorization(self._provider, request)

    def _recheck(self, request: ExecutionRequest, original: ReleaseAuthorization,
                 stage: str = config.STAGE_CANDIDATE_WRITE) -> None:
        gates.require_unchanged(self._fetch_authorization, request, original, stage)

    @staticmethod
    def _record_failure(recorder: repository.RunRecorder, stage: str, code: str, detail: str,
                        diagnostics: list[dict[str, Any]]) -> None:
        """Best effort: the original failure must surface even if history writes also fail."""
        try:
            recorder.event(stage, config.EVENT_FAILED, error_code=code, error_detail=detail,
                           details={"diagnostics": diagnostics} if diagnostics else None)
            recorder.update(status=config.STATUS_FAILED, failure_stage=stage, error_code=code,
                            error_detail=detail[:500], finished_at=repository.utc_now())
        except Exception as history_error:
            print(f"[MAPPING_RUN] could not record failure: {type(history_error).__name__}")
