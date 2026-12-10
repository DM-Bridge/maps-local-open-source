"""GoldLoadPipeline: load the stored candidate rows of ONE named mapping run into Gold.

The caller names the mapping run (``mapping_run_id``) and re-sends that run's execution request.
Nothing is selected by recency and no rows of another mapping run are read. Transformation and
validation are not repeated: candidate rows are exactly the rows the mapping run passed.

Order: select the run, authorization, release package pinned by the run, candidate reconciliation
and Gold table checks for EVERY Target; create missing Gold tables; journal every Target table's
Delta version; per Target (parents first) approval re-check and primary key MERGE; one lineage
commit for all Targets.

All or nothing across Targets is by COMPENSATION, not by a transaction (Lakehouse Delta commits one
table at a time). The single lineage commit is the commit marker of the load. A failure before it
restores every Target table to its journalled version; an interrupted attempt is restored by the
next attempt of the same mapping run before anything else is written. A table that got a commit not
made by that attempt is never restored (``ROLLBACK_REQUIRED``). Readers can see merged Targets
while a load runs, and Gold tables created by a failed load remain, empty. The caller must not run
loads that share a Gold table concurrently.

Retry: one history row per attempt in ``gold_load_run``. A completed load is returned, not run
again.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from typing import Any, Callable, Optional
from uuid import NAMESPACE_URL, uuid5

from pyspark.sql import functions as F

from . import mapping_config as config
from . import mapping_errors as errors
from . import mapping_gates as gates
from . import mapping_plan as planning
from . import mapping_registry as registry
from . import mapping_repository as repository
from .mapping_catalog import SparkTextPackageReader
from .mapping_contracts import AuthorizationProvider, ExecutionRequest, ReleaseAuthorization, ReleasePackageReader
from .mapping_engine import column_types, generates_key, guarded_write
from .mapping_pipeline import MappingExecutionPipeline
from .mapping_plan import ExecutionPlan, TablePlan


def _col(name: str) -> Any:
    return F.col("`" + name.replace("`", "``") + "`")


def load_run_id_for(mapping_run_id: str, attempt_no: int) -> str:
    return str(uuid5(NAMESPACE_URL, f"maps-gold-load:{mapping_run_id}:{attempt_no}"))


@dataclass
class TargetLoad:
    table: str
    candidate_count: int
    status: str = "PENDING"

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


class GoldLoadPipeline:
    def __init__(self, spark: Any, *, authorization_provider: AuthorizationProvider,
                 package_reader: Optional[ReleasePackageReader] = None):
        self._spark = spark
        self._provider = authorization_provider
        self._reader = package_reader or SparkTextPackageReader(spark)

    # ------------------------------------------------------------------ public
    def run(self, request_payload: Any, mapping_run_id: str, *, pipeline_run_id: str = "") -> dict[str, Any]:
        """Load one mapping run. Returns a summary, or records the failure and re-raises.

        Requests that do not identify a loadable mapping run are rejected before any history row.
        """
        request = ExecutionRequest.from_mapping(request_payload)
        mapping = self._select_run(request, mapping_run_id)
        attempts = repository.prior_gold_loads(self._spark, mapping_run_id)
        completed = [a for a in attempts if a["status"] in config.GOLD_LOAD_COMPLETED_STATUSES]
        pending_recovery = not completed and any(_journal(a).get("rollback") == config.ROLLBACK_PENDING for a in attempts)
        if completed or pending_recovery:
            authorization = gates.fetch_authorization(self._provider, request)
            gates.check_authorization(request, authorization)
            self._load_plan(request, authorization, mapping["package_sha256"])
        if pending_recovery:
            def recheck() -> None:
                gates.require_unchanged(lambda req: gates.fetch_authorization(self._provider, req),
                                        request, authorization, config.STAGE_GOLD_ROLLBACK)

            self._recover(attempts, recheck)
            attempts = repository.prior_gold_loads(self._spark, mapping_run_id)
            completed = [a for a in attempts if a["status"] in config.GOLD_LOAD_COMPLETED_STATUSES]
        if completed:
            done = max(completed, key=lambda a: a["attempt_no"])
            return {"status": "ALREADY_LOADED", "result_status": done["status"],
                    "mapping_run_id": mapping_run_id, "gold_load_run_id": done["gold_load_run_id"],
                    "attempt_no": done["attempt_no"], "candidate_count": done["candidate_count"],
                    "gold_write_count": done["gold_write_count"]}

        attempt_no = max((a["attempt_no"] for a in attempts), default=0) + 1
        recorder = repository.GoldLoadRecorder(self._spark, {
            "gold_load_run_id": load_run_id_for(mapping_run_id, attempt_no),
            "mapping_run_id": mapping_run_id, "idempotency_key": request.idempotency_key,
            "attempt_no": attempt_no, "pipeline_run_id": pipeline_run_id or None,
            "authorization_ref": None, "execution_mode": self._provider.mode,
            "package_sha256": mapping["package_sha256"], "status": config.STATUS_RUNNING,
            "candidate_count": None, "gold_write_count": None,
            "started_at": repository.utc_now(), "finished_at": None,
            "failure_stage": None, "error_code": None, "error_detail": None, "details_json": None,
        })
        recorder.save_run()
        current = {"stage": config.STAGE_GOLD_LOAD_GATE}
        try:
            return self._execute(request, mapping, recorder, current)
        except errors.MappingError as exc:
            self._fail(recorder, exc.stage or current["stage"], exc.code, exc.detail, exc.diagnostics)
            raise
        except Exception as exc:  # never leak values: only the exception type is recorded
            wrapped = errors.WriteError(errors.UNEXPECTED_ERROR, type(exc).__name__)
            self._fail(recorder, current["stage"], wrapped.code, wrapped.detail, [])
            raise wrapped from exc

    @staticmethod
    def _fail(recorder: repository.GoldLoadRecorder, stage: str, code: str, detail: str,
              diagnostics: list[dict[str, Any]]) -> None:
        MappingExecutionPipeline._record_failure(recorder, stage, code, detail, diagnostics)
        if _journal(recorder.run).get("rollback") == config.ROLLBACK_PENDING:
            try:  # visible to the caller; recovery itself relies on the journal, not on this status
                recorder.update(status=config.STATUS_ROLLBACK_REQUIRED)
            except Exception as history_error:
                print(f"[GOLD_LOAD] could not record failure: {type(history_error).__name__}")

    # ------------------------------------------------------------------ selection
    def _select_run(self, request: ExecutionRequest, mapping_run_id: Any) -> dict[str, Any]:
        def reject(code: str, detail: str) -> errors.GateError:
            return errors.GateError(code, detail, stage=config.STAGE_GOLD_LOAD_GATE)

        if not isinstance(mapping_run_id, str) or not mapping_run_id or mapping_run_id != mapping_run_id.strip():
            raise reject(errors.REQUEST_INVALID, "mapping_run_id must be a non-empty string")
        mapping = repository.mapping_run(self._spark, mapping_run_id)
        if mapping is None:
            raise reject(errors.MAPPING_RUN_NOT_FOUND, "no mapping run has this mapping_run_id")
        if mapping["request_fingerprint"] != request.fingerprint():
            raise reject(errors.MAPPING_RUN_REQUEST_MISMATCH,
                         "the request differs from the one the mapping run was executed with")
        if mapping["status"] in (config.STATUS_SUCCEEDED, config.STATUS_COMPLETED_WITH_QUARANTINE):
            raise reject(errors.MAPPING_RUN_NOT_LOADABLE,
                         f"status {mapping['status']}: made by the earlier engine, which loaded Gold itself; "
                         "it has no candidate rows")
        if mapping["status"] not in config.LOADABLE_STATUSES:
            raise reject(errors.MAPPING_RUN_NOT_LOADABLE,
                         f"status {mapping['status']}: candidate storage is not complete")
        if mapping["execution_mode"] != self._provider.mode:
            raise reject(errors.MAPPING_RUN_NOT_LOADABLE,
                         "the mapping run was executed under another authorization mode")
        return mapping

    # ------------------------------------------------------------------ load
    def _execute(self, request: ExecutionRequest, mapping: dict[str, Any],
                 recorder: repository.GoldLoadRecorder, current: dict[str, str]) -> dict[str, Any]:
        recorder.event(config.STAGE_GOLD_LOAD_GATE, config.EVENT_STARTED)
        authorization = gates.fetch_authorization(self._provider, request)
        gates.check_authorization(request, authorization)
        recorder.update(authorization_ref=authorization.authorization_ref)
        plan = self._load_plan(request, authorization, mapping["package_sha256"])
        targets, frames = self._read_candidates(plan, mapping)
        recorder.update(candidate_count=sum(t.candidate_count for t in targets))
        self._preflight_gold(plan, targets, frames)
        pending = [t for t in targets if t.candidate_count]
        for target in targets:
            if not target.candidate_count:
                target.status = config.TARGET_NO_ROWS
        self._require_no_open_load(mapping["mapping_run_id"], pending)
        recorder.event(config.STAGE_GOLD_LOAD_GATE, config.EVENT_SUCCEEDED,
                       details={"load_order": list(plan.load_order)})

        if pending:
            self._load_all(request, authorization, mapping, plan, pending, targets, frames, recorder, current)
        total = sum(t.candidate_count for t in targets)
        status = config.STATUS_GOLD_LOADED if total else config.STATUS_NOTHING_TO_LOAD
        recorder.update(status=status, gold_write_count=total, finished_at=repository.utc_now())
        return {"status": status, "mapping_run_id": mapping["mapping_run_id"],
                "gold_load_run_id": recorder.run["gold_load_run_id"],
                "attempt_no": recorder.run["attempt_no"], "execution_mode": self._provider.mode,
                "candidate_count": total, "gold_write_count": total,
                "targets": [t.as_dict() for t in targets]}

    def _load_plan(self, request: ExecutionRequest, authorization: ReleaseAuthorization,
                   pinned_sha256: str) -> ExecutionPlan:
        """The Target contract of exactly the release package the mapping run used."""
        if authorization.package_sha256 != pinned_sha256:
            raise errors.GateError(errors.RELEASE_REFERENCE_MISMATCH,
                                   "the approved package differs from the one the mapping run used",
                                   stage=config.STAGE_LOAD_RELEASE)
        try:
            text = self._reader.read_text(authorization.package_uri)
        except errors.MappingError:
            raise
        except Exception as exc:
            raise errors.GateError(errors.RELEASE_PACKAGE_UNREADABLE,
                                   f"package read failed: {type(exc).__name__}",
                                   stage=config.STAGE_LOAD_RELEASE) from exc
        package = planning.load_package(text, pinned_sha256)
        planning.check_package_references(package, request)
        return replace(planning.target_plan(package), package_sha256=pinned_sha256)

    def _read_candidates(self, plan: ExecutionPlan,
                         mapping: dict[str, Any]) -> tuple[list[TargetLoad], dict[str, Any]]:
        """This run's candidate rows per Target, reconciled with what the mapping run recorded."""
        def fail(detail: str) -> errors.GateError:
            return errors.GateError(errors.CANDIDATE_MISMATCH, detail, stage=config.STAGE_GOLD_LOAD_GATE)

        recorded = json.loads(mapping.get("details_json") or "{}").get("targets") or []
        expected = {item.get("table"): item.get("candidate_count") for item in recorded}
        if set(expected) != set(plan.load_order) or any(type(v) is not int for v in expected.values()):
            raise fail("the mapping run's recorded Targets differ from the release Target model")

        targets: list[TargetLoad] = []
        frames: dict[str, Any] = {}
        for name in plan.load_order:
            table, count = plan.tables[name], expected[name]
            targets.append(TargetLoad(table=name, candidate_count=count))
            ident = config.gold_candidate_table_identifier(name)
            if not self._spark.catalog.tableExists(ident):
                if count:
                    raise fail(f"candidate table {ident} does not exist")
                continue
            rows = self._spark.table(ident).where(
                (F.col("mapping_run_id") == mapping["mapping_run_id"]) & (F.col("target_table") == name))
            actual = rows.count()
            if actual != count:
                raise fail(f"{name}: {actual} candidate rows, the mapping run recorded {count}")
            if not count:
                continue
            types = column_types(self._spark, ident)
            if any(types.get(c.name.casefold()) != registry.spark_type_name(c.type) for c in table.columns):
                raise fail(f"{ident} does not hold the release's Target columns and types")
            foreign = ~(F.col("package_sha256").eqNullSafe(mapping["package_sha256"])
                        & F.col("disposition").isin(config.CANDIDATE_PASSED, config.DISPOSITION_WARNED))
            if rows.where(foreign).limit(1).count():
                raise fail(f"{name}: candidate rows carry another package digest or an unknown disposition")
            missing_key = None
            for key in table.pk:
                condition = _col(key).isNull()
                missing_key = condition if missing_key is None else missing_key | condition
            duplicated = rows.groupBy(*[_col(c) for c in table.pk]).count().where(F.col("count") > 1)
            if rows.where(missing_key).limit(1).count() or duplicated.limit(1).count():
                raise fail(f"{name}: candidate primary keys are null or duplicated")
            frames[name] = rows
        return targets, frames

    def _preflight_gold(self, plan: ExecutionPlan, targets: list[TargetLoad], frames: dict[str, Any]) -> None:
        """Every existing Gold table must fit before the first write: columns, types, key uniqueness."""
        problems: list[dict[str, str]] = []
        for target in targets:
            table = plan.tables[target.table]
            ident = config.gold_target_table_identifier(table.name)
            if not target.candidate_count or not self._spark.catalog.tableExists(ident):
                continue
            actual = column_types(self._spark, ident)
            wrong = [c for c in table.columns
                     if actual.get(c.name.casefold()) != registry.spark_type_name(c.type)]
            problems += [{"code": errors.GOLD_TABLE_SCHEMA_MISMATCH,
                          "detail": f"{ident}.{c.name} must exist with type {registry.spark_type_name(c.type)}"}
                         for c in wrong]
            if wrong:
                continue
            keys = [_col(c).alias(c) for c in table.pk]
            matched = self._spark.table(ident).select(*keys).join(
                frames[table.name].select(*keys), list(table.pk), "left_semi")
            if matched.groupBy(*[_col(c) for c in table.pk]).count().where(F.col("count") > 1).limit(1).count():
                problems.append({"code": errors.GOLD_TABLE_KEY_VIOLATION,
                                 "detail": f"{ident} already has several rows for a primary key to be merged"})
            if generates_key(table) and self._unverified_generated_key(table, frames[table.name]):
                problems.append(_unverified_key_problem(ident))
        if problems:
            raise errors.GateError(problems[0]["code"], f"{len(problems)} Gold table problem(s); first: "
                                   f"{problems[0]['detail']}", stage=config.STAGE_GOLD_LOAD_GATE,
                                   diagnostics=problems)

    def _unverified_generated_key(self, table: TablePlan, rows: Any) -> bool:
        """True when Gold already holds one of these generated keys and lineage cannot show that
        every earlier load of that key was this same record of this same Silver snapshot.

        A key with no lineage, another record id or another snapshot id is never merged over: the
        record id is positional, so a republished file can give the same id to different content.
        """
        key = _col(table.pk[0]).cast("string").alias("key_ref")
        held = self._spark.table(config.gold_target_table_identifier(table.name)).select(key).join(
            rows.select(key, "source_record_id", "silver_snapshot_id"), "key_ref")
        if not self._spark.catalog.tableExists(config.GOLD_LINEAGE_TABLE):
            return bool(held.limit(1).count())
        owners = self._spark.table(config.GOLD_LINEAGE_TABLE).where(F.col("target_table") == table.name).select(
            F.col("target_row_ref").alias("key_ref"), F.col("source_record_id").alias("owner_record_id"),
            F.col("silver_snapshot_id").alias("owner_snapshot_id"))
        same = (F.col("owner_record_id").eqNullSafe(F.col("source_record_id"))
                & F.col("owner_snapshot_id").eqNullSafe(F.col("silver_snapshot_id")))
        # A left join: a held key without any lineage row has a NULL owner and is not "same".
        return bool(held.join(owners, "key_ref", "left").where(~same).limit(1).count())

    def _require_no_open_load(self, mapping_run_id: str, pending: list[TargetLoad]) -> None:
        """Another mapping run's unfinished load on the same table must be recovered first: merging
        on top of it would make its rollback impossible."""
        wanted = {config.gold_target_table_identifier(t.table).casefold() for t in pending}
        for other in repository.uncompleted_gold_loads(self._spark):
            journal = _journal(other)
            if other["mapping_run_id"] == mapping_run_id or journal.get("rollback") != config.ROLLBACK_PENDING:
                continue
            shared = [e["table"] for e in journal["tables"] if e["table"].casefold() in wanted]
            if shared and not self._committed(other["mapping_run_id"], journal):
                raise errors.GateError(
                    errors.GOLD_ROLLBACK_PENDING,
                    f"load of mapping run {other['mapping_run_id']} is unfinished on {', '.join(shared)}; "
                    "run that load again to recover it", stage=config.STAGE_GOLD_LOAD_GATE)

    # ------------------------------------------------------------------ writes
    def _load_all(self, request: ExecutionRequest, authorization: ReleaseAuthorization,
                  mapping: dict[str, Any], plan: ExecutionPlan, pending: list[TargetLoad],
                  targets: list[TargetLoad], frames: dict[str, Any],
                  recorder: repository.GoldLoadRecorder, current: dict[str, str]) -> None:
        spark, run_id = self._spark, mapping["mapping_run_id"]
        if any(repository.count_run(spark, config.GOLD_LINEAGE_TABLE, run_id, t.table) for t in pending):
            raise errors.GateError(errors.CANDIDATE_MISMATCH,
                                   "lineage already exists for this mapping run without a completed load",
                                   stage=config.STAGE_GOLD_LOAD_GATE)

        def recheck(stage: str) -> None:  # approval may have been revoked since the gate
            gates.require_unchanged(lambda r: gates.fetch_authorization(self._provider, r), request,
                                    authorization, stage)

        # Create missing tables first, so every Target has a version to restore to.
        for target in pending:
            table = plan.tables[target.table]
            ident = config.gold_target_table_identifier(table.name)
            if spark.catalog.tableExists(ident):
                continue

            def create(ident: str = ident, table: TablePlan = table) -> None:
                recheck(config.STAGE_GOLD_WRITE)
                repository.ensure_table(spark, ident, [
                    (c.name, registry.spark_type_name(c.type), c.nullable) for c in table.columns])

            current["stage"] = config.STAGE_GOLD_WRITE
            guarded_write(recorder, config.STAGE_GOLD_WRITE, errors.GOLD_WRITE_FAILED, table.name, create)

        journal = {"rollback": config.ROLLBACK_PENDING, "tag": f"maps-gold-load:{recorder.run['gold_load_run_id']}",
                   "tables": []}
        for target in pending:
            ident = config.gold_target_table_identifier(target.table)
            journal["tables"].append({"name": target.table, "table": ident,
                                      "pre_version": repository.table_history(spark, ident)[-1]["version"],
                                      "candidate_count": target.candidate_count})
        recorder.update(details_json=_details(targets, journal))  # durable before the first MERGE

        try:
            with repository.commit_tag(spark, journal["tag"]):
                for target in pending:
                    self._merge_target(plan.tables[target.table], target, frames[target.table],
                                       recorder, current, recheck)
                current["stage"] = config.STAGE_LINEAGE_WRITE
                self._commit(plan, pending, frames, journal, recorder)
        except Exception:
            try:
                committed = self._committed(run_id, journal)
                if not committed:
                    self._rollback(journal, recorder)
            except errors.MappingError:
                raise  # the journal stays PENDING
            except Exception as exc:
                raise errors.WriteError(errors.ROLLBACK_FAILED, f"rollback failed: {type(exc).__name__}",
                                        stage=config.STAGE_GOLD_ROLLBACK) from exc
            if not committed:
                for target in pending:
                    target.status = config.TARGET_ROLLED_BACK
                journal["rollback"] = config.ROLLBACK_DONE
                recorder.run["details_json"] = _details(targets, journal)
                raise
        for target in pending:
            target.status = config.TARGET_LOADED
        journal["rollback"] = config.ROLLBACK_NOT_NEEDED
        recorder.update(details_json=_details(targets, journal))

    def _merge_target(self, table: TablePlan, target: TargetLoad, rows: Any,
                      recorder: repository.GoldLoadRecorder, current: dict[str, str],
                      recheck: Callable[[str], None]) -> None:
        def merge() -> None:
            recheck(config.STAGE_GOLD_WRITE)
            # Again after this load journalled the table version: a commit made since the gate is seen
            # here, and one made after this check is caught as a concurrent commit.
            if generates_key(table) and self._unverified_generated_key(table, rows):
                problem = _unverified_key_problem(config.gold_target_table_identifier(table.name))
                raise errors.GateError(problem["code"], problem["detail"], stage=config.STAGE_GOLD_WRITE)
            repository.merge_into_gold(self._spark, rows.select(*[_col(c.name) for c in table.columns]),
                                       config.gold_target_table_identifier(table.name), table.pk)

        current["stage"] = config.STAGE_GOLD_WRITE
        guarded_write(recorder, config.STAGE_GOLD_WRITE, errors.GOLD_WRITE_FAILED, table.name, merge,
                      input_count=target.candidate_count, success_count=target.candidate_count)

    def _commit(self, plan: ExecutionPlan, pending: list[TargetLoad], frames: dict[str, Any],
                journal: dict[str, Any], recorder: repository.GoldLoadRecorder) -> None:
        """ONE lineage commit for all Targets. Until it exists the load can be rolled back."""
        run_id = recorder.run["mapping_run_id"]
        lineage = None
        for target in pending:
            table = plan.tables[target.table]
            if len(table.pk) == 1:
                reference = _col(table.pk[0]).cast("string")
            else:  # composite key: structured JSON in primary-key column order
                reference = F.to_json(F.struct(*[_col(c).alias(c) for c in table.pk]))
            part = frames[target.table].select(
                "mapping_run_id", "idempotency_key", "target_table",
                F.lit("TARGET_KEY").alias("target_row_ref_type"), reference.alias("target_row_ref"),
                "source_record_id", "file_id", "batch_id", "silver_snapshot_id", "mapping_release_id",
                "target_model_revision", F.current_timestamp().alias("linked_at"))
            lineage = part if lineage is None else lineage.unionByName(part)

        def write() -> None:
            # A RESTORE here means someone else rolled this load back while it was running.
            foreign = [e["table"] for e in journal["tables"] if self._foreign_commits(e, journal["tag"])
                       or any(c["operation"] == "RESTORE" for c in self._newer_commits(e))]
            if foreign:
                raise errors.WriteError(errors.GOLD_CONCURRENT_COMMIT,
                                        f"another commit changed {', '.join(foreign)} during the load",
                                        stage=config.STAGE_LINEAGE_WRITE)
            repository.insert_missing(self._spark, lineage, config.GOLD_LINEAGE_TABLE,
                                      ("mapping_run_id", "target_table", "source_record_id"))
            if not self._committed(run_id, journal):
                raise errors.WriteError(errors.RECONCILIATION_FAILED,
                                        "lineage rows differ from candidate rows",
                                        stage=config.STAGE_LINEAGE_WRITE)

        total = sum(t.candidate_count for t in pending)
        guarded_write(recorder, config.STAGE_LINEAGE_WRITE, errors.LINEAGE_WRITE_FAILED, "gold_record_lineage",
                      write, input_count=total, success_count=total)

    # ------------------------------------------------------------------ compensation
    def _committed(self, mapping_run_id: str, journal: dict[str, Any]) -> bool:
        return all(repository.count_run(self._spark, config.GOLD_LINEAGE_TABLE, mapping_run_id, e["name"])
                   == e["candidate_count"] for e in journal["tables"])

    def _newer_commits(self, entry: dict[str, Any]) -> list[dict[str, Any]]:
        return [c for c in repository.table_history(self._spark, entry["table"])
                if c["version"] > entry["pre_version"] and c["operation"] not in config.MAINTENANCE_OPERATIONS]

    def _foreign_commits(self, entry: dict[str, Any], tag: str) -> list[dict[str, Any]]:
        return [c for c in self._newer_commits(entry)
                if c["userMetadata"] != tag and not _restores(c, entry["pre_version"])]

    def _rollback(self, journal: dict[str, Any], recorder: repository.GoldLoadRecorder) -> None:
        """Restore every journalled table, children first. All are checked before any is restored."""
        blocked = [e["table"] for e in journal["tables"] if self._foreign_commits(e, journal["tag"])]
        if blocked:
            detail = f"not restored: {', '.join(blocked)} has commits this load did not make"
            recorder.event(config.STAGE_GOLD_ROLLBACK, config.EVENT_FAILED,
                           error_code=errors.ROLLBACK_BLOCKED, error_detail=detail)
            raise errors.WriteError(errors.ROLLBACK_BLOCKED, detail, stage=config.STAGE_GOLD_ROLLBACK)
        recorder.event(config.STAGE_GOLD_ROLLBACK, config.EVENT_STARTED)
        with repository.commit_tag(self._spark, journal["tag"]):
            for entry in reversed(journal["tables"]):
                newer = self._newer_commits(entry)
                if newer and not _restores(newer[-1], entry["pre_version"]):
                    repository.restore_table(self._spark, entry["table"], entry["pre_version"])
        recorder.event(config.STAGE_GOLD_ROLLBACK, config.EVENT_SUCCEEDED,
                       details={"restored": [e["table"] for e in journal["tables"]]})

    def _recover(self, attempts: list[dict[str, Any]], recheck: Callable[[], None]) -> None:
        """Settle an earlier attempt that left its journal PENDING: completed if its lineage commit
        exists, otherwise rolled back under the current approval."""
        for row in sorted(attempts, key=lambda a: a["attempt_no"]):
            journal = _journal(row)
            if journal.get("rollback") != config.ROLLBACK_PENDING:
                continue
            recheck()
            recorder = repository.GoldLoadRecorder(self._spark, dict(row))
            details = json.loads(row["details_json"])
            committed = self._committed(row["mapping_run_id"], journal)
            if not committed:
                try:
                    self._rollback(journal, recorder)
                except errors.MappingError:
                    recorder.update(status=config.STATUS_ROLLBACK_REQUIRED)
                    raise
                except Exception as exc:
                    recorder.update(status=config.STATUS_ROLLBACK_REQUIRED)
                    raise errors.WriteError(errors.ROLLBACK_FAILED, f"rollback failed: {type(exc).__name__}",
                                            stage=config.STAGE_GOLD_ROLLBACK) from exc
            names = {e["name"] for e in journal["tables"]}
            for target in details["targets"]:
                if target["table"] in names:
                    target["status"] = config.TARGET_LOADED if committed else config.TARGET_ROLLED_BACK
            details["rollback"] = config.ROLLBACK_NOT_NEEDED if committed else config.ROLLBACK_DONE
            changes: dict[str, Any] = {"details_json": json.dumps(details, sort_keys=True),
                                       "status": config.STATUS_GOLD_LOADED if committed else config.STATUS_FAILED,
                                       "finished_at": repository.utc_now()}
            if committed:
                changes.update(gold_write_count=row["candidate_count"], failure_stage=None, error_code=None,
                               error_detail=None)
            recorder.update(**changes)


def _unverified_key_problem(ident: str) -> dict[str, str]:
    return {"code": errors.GOLD_TABLE_KEY_VIOLATION,
            "detail": f"{ident} holds a generated key whose lineage is not this record of this Silver snapshot"}


def _restores(commit: dict[str, Any], version: int) -> bool:
    return commit["operation"] == "RESTORE" and str((commit["operationParameters"] or {}).get("version")) == str(version)


def _journal(run: dict[str, Any]) -> dict[str, Any]:
    details = json.loads(run.get("details_json") or "{}")
    return details if "rollback" in details else {}


def _details(targets: list[TargetLoad], journal: dict[str, Any]) -> str:
    return json.dumps({"targets": [t.as_dict() for t in targets], **journal}, sort_keys=True)
