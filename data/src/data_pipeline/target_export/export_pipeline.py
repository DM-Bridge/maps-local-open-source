"""TargetExportPipeline: one CSV file per approved Target of ONE named Gold load run.

Gold tables are cumulative and carry no run column, so they are never read. The rows a load put into
Gold are the insert-only candidate rows of its mapping run, which ``Gold_Load`` merges unchanged;
the load's lineage commit proves which of them are in Gold. Both are checked against the counts the
load recorded before a Target is written. The files therefore hold the values as this load wrote
them, even if a later load has changed the same Gold keys since.

Nothing in Gold or in the Gold load history is written. A rejected request records nothing. After
that every Target has one row in ``target_export``; a file is ``downloadable`` only after it has been
moved to its final name and its size checked. Running the same Gold load run again keeps the files
that are still intact and writes only the others. The caller must not export one run concurrently.
"""

from __future__ import annotations

import json
import re
import tempfile
from dataclasses import fields
from pathlib import Path
from typing import Any, Optional
from uuid import uuid4

from pyspark.sql import functions as F

from mapping_run import mapping_config as config
from mapping_run import mapping_plan as planning
from mapping_run import mapping_registry as registry
from mapping_run import mapping_repository
from mapping_run.backend_authorization import delivery_root
from mapping_run.mapping_catalog import SparkTextPackageReader
from mapping_run.mapping_contracts import ExecutionRequest
from mapping_run.mapping_engine import column_types
from mapping_run.mapping_plan import ExecutionPlan, TablePlan

from . import csv_format
from . import export_config as settings
from . import export_repository
from .export_store import NotebookFileStore

_SAFE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
_TIME_ZONE_CONF = "spark.sql.session.timeZone"
_SUMMARY_FIELDS = ("target_table_id", "target_table", "status", "downloadable", "object_key", "file_uri",
                   "row_count", "file_size_bytes", "file_sha256", "error_code", "error_detail")


class ExportError(Exception):
    """A coded failure. ``detail`` holds identifiers and counts only, never values."""

    def __init__(self, code: str, detail: str):
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


def _col(name: str) -> Any:
    return F.col("`" + name.replace("`", "``") + "`")


class TargetExportPipeline:
    def __init__(self, spark: Any, *, store: Any, root: str, package_reader: Any = None):
        """``root`` is the OneLake delivery root (``.../Files/pipeline``) of the environment."""
        self._spark = spark
        self._store = store
        self._root = root.rstrip("/")
        self._reader = package_reader or SparkTextPackageReader(spark)

    # ------------------------------------------------------------------ public
    def run(self, customer_id: str, batch_id: str, gold_load_run_id: str, *,
            pipeline_run_id: str = "") -> dict[str, Any]:
        """Export one Gold load run and return the summary. Target failures are in the summary and in
        ``target_export``; call ``require_complete`` to turn them into a failure."""
        for name, value in (("customer_id", customer_id), ("batch_id", batch_id),
                            ("gold_load_run_id", gold_load_run_id)):
            if not isinstance(value, str) or not _SAFE_ID.fullmatch(value):
                raise ExportError(settings.REQUEST_INVALID, f"{name} must be a non-empty identifier")
        load, mapping = self._select_run(batch_id, gold_load_run_id)
        plan = self._approved_plan(customer_id, batch_id, load, mapping)
        if load["status"] == config.STATUS_RUNNING:
            raise ExportError(settings.GOLD_RUN_NOT_FINISHED, "the Gold load run is still RUNNING")
        completed = load["status"] in config.GOLD_LOAD_COMPLETED_STATUSES
        counts = self._loaded_counts(load, plan) if completed else {}

        previous = export_repository.export_rows(self._spark, gold_load_run_id)
        if any(row["customer_id"] != customer_id for row in previous.values()):
            raise ExportError(settings.CUSTOMER_UNVERIFIED, "this run was exported for another customer")
        attempt_no = max((row["attempt_no"] for row in previous.values()), default=0) + 1
        target_version, table_ids = self._target_identity(customer_id, batch_id, plan)
        folder = settings.export_folder_key(customer_id, batch_id, gold_load_run_id)

        def row(name: str, status: str, **values: Any) -> dict[str, Any]:
            result = {field.name: None for field in export_repository.EXPORT_SCHEMA.fields}
            result.update(
                gold_load_run_id=gold_load_run_id, target_table=name, target_table_id=table_ids.get(name),
                mapping_run_id=mapping["mapping_run_id"], customer_id=customer_id, batch_id=batch_id,
                mapping_release_id=mapping["mapping_release_id"], target_version=target_version,
                target_model_revision=plan.target_model_revision, status=status, downloadable=False,
                pipeline_run_id=pipeline_run_id or None, attempt_no=attempt_no,
                updated_at=mapping_repository.utc_now())
            result.update(values)
            return result

        results: dict[str, dict[str, Any]] = {}
        listed: list[dict[str, Any]] = []  # rows to record before any file is written
        pending: list[str] = []
        for name in plan.load_order:
            if not completed:
                results[name] = row(name, settings.STATUS_GOLD_LOAD_FAILED,
                                    error_code=settings.GOLD_LOAD_NOT_COMPLETED,
                                    error_detail=f"Gold load run status {load['status']}"
                                                 f" ({load.get('error_code') or 'no error code'})")
            elif not counts[name]:
                results[name] = row(name, settings.STATUS_NO_ROWS, row_count=0)
            elif self._still_available(previous.get(name), counts[name], f"{folder}/{settings.file_name(name)}"):
                results[name] = previous[name]
                continue
            else:
                results[name] = row(name, settings.STATUS_PENDING)
                pending.append(name)
            listed.append(results[name])
        export_repository.save_rows(self._spark, listed)

        time_zone = self._spark.conf.get(_TIME_ZONE_CONF, None)
        self._spark.conf.set(_TIME_ZONE_CONF, "UTC")  # TIMESTAMP text is written in UTC
        try:
            for name in pending:
                export_repository.save_rows(self._spark, [row(name, settings.STATUS_EXPORTING)])
                key = f"{folder}/{settings.file_name(name)}"
                try:
                    size, digest = self._export_target(plan.tables[name], counts[name], load, mapping, key)
                    results[name] = row(name, settings.STATUS_AVAILABLE, downloadable=True, object_key=key,
                                        file_uri=f"{self._root}/{key}", row_count=counts[name],
                                        file_size_bytes=size, file_sha256=digest)
                except ExportError as exc:
                    results[name] = row(name, settings.STATUS_EXPORT_FAILED, error_code=exc.code,
                                        error_detail=exc.detail)
                except Exception as exc:  # never leak values: only the exception type is recorded
                    results[name] = row(name, settings.STATUS_EXPORT_FAILED, error_code=settings.WRITE_FAILED,
                                        error_detail=f"{type(exc).__name__} while exporting {name}")
                export_repository.save_rows(self._spark, [results[name]])
        finally:
            if time_zone is None:
                self._spark.conf.unset(_TIME_ZONE_CONF)
            else:
                self._spark.conf.set(_TIME_ZONE_CONF, time_zone)

        targets = [results[name] for name in plan.load_order]
        return {"status": _result_status(targets), "customer_id": customer_id, "batch_id": batch_id,
                "gold_load_run_id": gold_load_run_id, "mapping_run_id": mapping["mapping_run_id"],
                "gold_load_status": load["status"], "mapping_release_id": mapping["mapping_release_id"],
                "target_version": target_version, "export_folder": folder, "attempt_no": attempt_no,
                "targets": [{field: item[field] for field in _SUMMARY_FIELDS} for item in targets]}

    # ------------------------------------------------------------------ selection
    def _select_run(self, batch_id: str, gold_load_run_id: str) -> tuple[dict[str, Any], dict[str, Any]]:
        load = export_repository.gold_load_run(self._spark, gold_load_run_id)
        if load is None:
            raise ExportError(settings.GOLD_RUN_NOT_FOUND, "no Gold load run has this gold_load_run_id")
        mapping = mapping_repository.mapping_run(self._spark, load["mapping_run_id"])
        if mapping is None:
            raise ExportError(settings.GOLD_RUN_INCONSISTENT, "the Gold load run's mapping run is not recorded")
        if mapping["batch_id"] != batch_id:
            raise ExportError(settings.BATCH_MISMATCH, "batch_id differs from the Gold load run's batch")
        if load["package_sha256"] != mapping["package_sha256"]:
            raise ExportError(settings.GOLD_RUN_INCONSISTENT,
                              "the Gold load run and its mapping run name different release packages")
        return load, mapping

    def _approved_plan(self, customer_id: str, batch_id: str, load: dict[str, Any],
                       mapping: dict[str, Any]) -> ExecutionPlan:
        """The Target contract of exactly the release package the load used.

        The run history has no customer id. The approved package is stored under the customer and
        batch, so finding a package with the run's digest there is what verifies ``customer_id``.
        """
        sha = load["package_sha256"]
        key = settings.release_package_key(customer_id, batch_id, mapping["mapping_release_id"], sha)
        try:
            package = planning.load_package(self._reader.read_text(f"{self._root}/{key}"), sha)
        except Exception as exc:
            raise ExportError(settings.CUSTOMER_UNVERIFIED,
                              "no release package with the run's digest is readable for this customer and "
                              f"batch ({type(exc).__name__})") from exc
        request = ExecutionRequest(**{f.name: mapping.get(f.name) for f in fields(ExecutionRequest)})
        planning.check_package_references(package, request)
        return planning.target_plan(package)

    @staticmethod
    def _loaded_counts(load: dict[str, Any], plan: ExecutionPlan) -> dict[str, int]:
        """Rows per Target that this completed load recorded as put into Gold."""
        def fail(detail: str) -> ExportError:
            return ExportError(settings.GOLD_RUN_INCONSISTENT, detail)

        if load["status"] == config.STATUS_NOTHING_TO_LOAD:
            if load["candidate_count"] != 0:
                raise fail("a NOTHING_TO_LOAD run records candidate rows")
            return {name: 0 for name in plan.load_order}
        recorded = json.loads(load.get("details_json") or "{}").get("targets") or []
        counts = {item.get("table"): item.get("candidate_count") for item in recorded}
        if set(counts) != set(plan.load_order) or any(type(v) is not int or v < 0 for v in counts.values()):
            raise fail("the Gold load run's recorded Targets differ from the release Target model")
        if any(item.get("status") != (config.TARGET_LOADED if item["candidate_count"] else config.TARGET_NO_ROWS)
               for item in recorded):
            raise fail("a Target of the completed Gold load run is not recorded as loaded")
        if sum(counts.values()) != load["gold_write_count"]:
            raise fail("the recorded Target counts differ from the run's Gold write count")
        return counts

    def _target_identity(self, customer_id: str, batch_id: str,
                         plan: ExecutionPlan) -> tuple[Optional[str], dict[str, str]]:
        """``targetVersion`` and ``tableId`` from the delivered Target model. The release package has
        neither. Informational: if the one matching document cannot be read, both stay empty."""
        base = f"{self._root}/{settings.project_key(customer_id, batch_id)}/target_model"
        expected = {"customerId": customer_id, "batchId": batch_id, "targetDecisionId": plan.target_model_id,
                    "targetFingerprint": plan.target_model_revision, "mappingRevision": plan.mapping_revision}
        try:
            found = []
            for version in self._store.directories(base):
                uri = f"{base}/{version}/{plan.target_model_id}/mapping-{plan.mapping_revision}.json"
                if self._store.size(uri) is None:
                    continue
                document = json.loads(self._reader.read_text(uri))
                if document.get("targetVersion") == version and all(
                        document.get(name) == value for name, value in expected.items()):
                    found.append(document)
            if len(found) != 1:
                print(f"[TARGET_EXPORT] {len(found)} matching Target model documents; table ids left empty")
                return None, {}
            tables = found[0].get("tables") or [found[0].get("table")]  # JOIN deliveries hold one "table"
            ids = {t.get("tableName") or t.get("name"): t.get("tableId") for t in tables if isinstance(t, dict)}
            return found[0]["targetVersion"], ids
        except Exception as exc:
            print(f"[TARGET_EXPORT] Target model document unreadable: {type(exc).__name__}")
            return None, {}

    # ------------------------------------------------------------------ files
    def _still_available(self, row: Optional[dict[str, Any]], count: int, key: str) -> bool:
        return bool(row and row["status"] == settings.STATUS_AVAILABLE and row["object_key"] == key
                    and row["row_count"] == count and row["file_size_bytes"] is not None
                    and self._store.size(f"{self._root}/{key}") == row["file_size_bytes"])

    def _loaded_rows(self, table: TablePlan, count: int, load: dict[str, Any], mapping: dict[str, Any]) -> Any:
        """This run's rows of one Target, proven to be the rows the load put into Gold."""
        def fail(detail: str) -> ExportError:
            return ExportError(settings.ROWS_MISMATCH, f"{table.name}: {detail}")

        ident = config.gold_candidate_table_identifier(table.name)
        if not self._spark.catalog.tableExists(ident):
            raise fail("the candidate table does not exist")
        types = column_types(self._spark, ident)
        if any(types.get(c.name.casefold()) != registry.spark_type_name(c.type) for c in table.columns):
            raise fail("the candidate table does not hold the approved columns and types")
        run = (F.col("mapping_run_id") == mapping["mapping_run_id"]) & (F.col("target_table") == table.name)
        rows = self._spark.table(ident).where(run)
        actual = rows.count()
        if actual != count:
            raise fail(f"{actual} candidate rows, the Gold load recorded {count}")
        own = (F.col("batch_id").eqNullSafe(mapping["batch_id"]) & F.col("file_id").eqNullSafe(mapping["file_id"])
               & F.col("package_sha256").eqNullSafe(load["package_sha256"])
               & F.col("disposition").isin(config.CANDIDATE_PASSED, config.DISPOSITION_WARNED))
        if rows.where(~own).limit(1).count():
            raise fail("candidate rows carry another batch, file, package digest or an unknown disposition")
        if not self._spark.catalog.tableExists(config.GOLD_LINEAGE_TABLE):
            raise fail("the lineage table does not exist")
        linked = self._spark.table(config.GOLD_LINEAGE_TABLE).where(run)
        records = rows.select("source_record_id")
        if (linked.count() != count or records.distinct().count() != count
                or records.join(linked.where(F.col("batch_id") == mapping["batch_id"])
                                .select("source_record_id"), "source_record_id", "left_anti").limit(1).count()):
            raise fail("lineage does not show exactly these rows as loaded into Gold")
        return rows

    def _export_target(self, table: TablePlan, count: int, load: dict[str, Any], mapping: dict[str, Any],
                       key: str) -> tuple[int, str]:
        """Write locally, upload under a staging name, then rename to the final name."""
        values = []
        for column in table.columns:  # approved names in approved order; no technical column
            value = _col(column.name)
            if column.type in ("DATE", "TIMESTAMP"):
                value = F.date_format(value, csv_format.DATE_PATTERN if column.type == "DATE"
                                      else csv_format.TIMESTAMP_PATTERN)
            values.append(value.alias(column.name))
        rows = self._loaded_rows(table, count, load, mapping)
        ordered = rows.orderBy(*[_col(name) for name in table.pk]).select(*values)

        final = f"{self._root}/{key}"
        folder, name = final.rsplit("/", 1)
        staging = f"{folder}/{settings.STAGING_FOLDER}/{name}.{uuid4().hex}"
        with tempfile.TemporaryDirectory() as scratch:
            local = str(Path(scratch) / name)
            written, size, digest = csv_format.write_file(
                local, [c.name for c in table.columns], ordered.toLocalIterator())
            if written != count:
                raise ExportError(settings.ROWS_MISMATCH, f"{table.name}: wrote {written} of {count} rows")
            try:
                self._store.upload(local, staging)
                self._require_size(staging, size, table.name)
                self._store.move(staging, final)
                self._require_size(final, size, table.name)
            finally:
                try:  # a failed clean-up must not replace the real result
                    self._store.delete(staging)
                except Exception as exc:
                    print(f"[TARGET_EXPORT] staging file not removed: {type(exc).__name__}")
        return size, digest

    def _require_size(self, uri: str, size: int, table: str) -> None:
        if self._store.size(uri) != size:
            raise ExportError(settings.WRITE_FAILED, f"{table}: the stored file size differs from the written file")


def _result_status(targets: list[dict[str, Any]]) -> str:
    statuses = {item["status"] for item in targets}
    if settings.STATUS_GOLD_LOAD_FAILED in statuses:
        return settings.RESULT_GOLD_LOAD_FAILED
    if statuses - set(settings.DONE_STATUSES):
        return (settings.RESULT_PARTIALLY_FAILED if settings.STATUS_AVAILABLE in statuses
                else settings.RESULT_FAILED)
    return (settings.RESULT_EXPORTED if settings.STATUS_AVAILABLE in statuses
            else settings.RESULT_NOTHING_TO_EXPORT)


def require_complete(summary: dict[str, Any]) -> None:
    """Fail the activity unless every Target is AVAILABLE or NO_ROWS. Results are already recorded."""
    if summary["status"] in (settings.RESULT_EXPORTED, settings.RESULT_NOTHING_TO_EXPORT):
        return
    failed = ", ".join(f"{t['target_table']}={t['error_code']}" for t in summary["targets"]
                       if t["status"] not in settings.DONE_STATUSES)
    raise ExportError(settings.INCOMPLETE,
                      f"{summary['status']} for gold_load_run_id {summary['gold_load_run_id']}: {failed}")


def run_export_job(spark: Any, notebookutils: Any, *, customer_id: str, batch_id: str, gold_load_run_id: str,
                   pipeline_run_id: str, root: str) -> dict[str, Any]:
    """Notebook entry point. ``root`` comes from the environment settings, never from the caller."""
    pipeline = TargetExportPipeline(spark, store=NotebookFileStore(notebookutils.fs), root=delivery_root(root))
    return pipeline.run(customer_id, batch_id, gold_load_run_id, pipeline_run_id=pipeline_run_id)
