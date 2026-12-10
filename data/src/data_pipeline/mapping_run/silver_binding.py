"""Verify the current Fabric metadata against the application SQL release pin."""
from __future__ import annotations

from pyspark.sql import functions as F

from . import mapping_config as config
from . import mapping_errors as errors
from .mapping_catalog import (FabricDqCatalog, FabricSchemaCatalog, FabricSilverSnapshotCatalog,
                              latest_scoped_attempt, read_snapshot)
from .mapping_gates import check_snapshot_schema_and_dq
from .source_join import BoundSilver, join_silver


class PinnedSilverCatalog(FabricSilverSnapshotCatalog):
    def __init__(self, spark, request, pin: dict):
        super().__init__(spark)
        self._request = request
        self._pin = pin

    def get_snapshot(self, file_id, batch_id, silver_snapshot_id):
        request, pin = self._request, self._pin
        snapshot = super().get_snapshot(file_id, batch_id, silver_snapshot_id)
        if snapshot is None:
            raise errors.GateError(errors.SILVER_NOT_PUBLISHED, "pinned Silver snapshot is missing", stage=config.STAGE_GATE)
        if ((file_id, batch_id, silver_snapshot_id) != (request.file_id, request.batch_id, request.silver_snapshot_id)
                or (pin["fileId"], pin["batchId"], pin["silverSnapshotId"], pin["sourceSchemaId"],
                    pin["sourceSchemaSha256"], pin["dqRunId"], pin["dqRuleRevision"])
                != (file_id, batch_id, silver_snapshot_id, request.source_schema_id,
                    request.source_schema_sha256, request.dq_run_id, request.dq_rule_revision)
                or snapshot.table != config.silver_table_identifier(file_id)
                or (snapshot.table, snapshot.delta_version, snapshot.row_count)
                != (pin["silverTable"], pin["silverDeltaVersion"], pin["loadedRowCount"])
                or type(snapshot.delta_version) is not int or snapshot.delta_version < 0
                or type(snapshot.row_count) is not int or snapshot.row_count < 0):
            raise errors.GateError(errors.SILVER_SNAPSHOT_MISMATCH, "Silver manifest differs from the execution pin",
                                   stage=config.STAGE_GATE)

        load = latest_scoped_attempt(self._spark, config.SILVER_LOAD_HISTORY_TABLE, file_id, batch_id)
        if (load is None or (load["silver_load_run_id"], load["silver_snapshot_id"], load["attempt_no"],
                             load["run_status"], load["copy_status"], load["loaded_row_count"], load["candidate_row_count"])
                != (pin["silverLoadRunId"], silver_snapshot_id, pin["silverAttemptNo"],
                    "SUCCEEDED", "COMPLETED", pin["loadedRowCount"], pin["candidateRowCount"])
                or load.get("error_code") or load.get("failed_stage") or load.get("completed_at") is None):
            raise errors.GateError(errors.SILVER_SNAPSHOT_MISMATCH, "current Silver attempt differs from the execution pin",
                                   stage=config.STAGE_GATE)

        dq = latest_scoped_attempt(self._spark, config.DQ_RUN_HISTORY_TABLE, file_id, batch_id)
        if (dq is None or (dq["dq_run_id"], dq["attempt_no"], dq["rule_set_version"], dq["schema_id"],
                           dq["run_status"], dq["publish_status"])
                != (request.dq_run_id, pin["dqAttemptNo"], request.dq_rule_revision, request.source_schema_id,
                    "SUCCEEDED", "CANDIDATE_PUBLISHED")
                or dq.get("error_code") or dq.get("failed_stage") or dq.get("completed_at") is None):
            raise errors.GateError(errors.DQ_VERSION_MISMATCH, "current DQ attempt differs from the execution pin",
                                   stage=config.STAGE_GATE)
        return snapshot

    def verify(self):
        return check_snapshot_schema_and_dq(self._request, self, FabricSchemaCatalog(self._spark),
                                            FabricDqCatalog(self._spark))

    def verify_readable_columns(self) -> list[str]:
        return self.read_verified().frame.columns

    def read_verified(self) -> BoundSilver:
        snapshot = self.verify()
        frame = read_snapshot(self._spark, snapshot)
        columns = frame.columns
        scope = {
            config.FILE_ID_COLUMN: snapshot.file_id,
            config.BATCH_ID_COLUMN: snapshot.batch_id,
            config.DQ_RUN_ID_COLUMN: snapshot.dq_run_id,
        }
        if not set(scope) <= set(columns):
            raise errors.GateError(errors.SILVER_SNAPSHOT_MISMATCH, "Silver lineage columns are missing",
                                   stage=config.STAGE_BIND)
        scoped = frame.filter((F.col(config.FILE_ID_COLUMN) == snapshot.file_id)
                              & (F.col(config.BATCH_ID_COLUMN) == snapshot.batch_id))
        stats = scoped.agg(F.count("*"), F.count(F.when(
            ~F.col(config.DQ_RUN_ID_COLUMN).eqNullSafe(snapshot.dq_run_id), 1))).first()
        if stats[0] != snapshot.row_count or stats[1]:
            raise errors.GateError(errors.SILVER_SNAPSHOT_MISMATCH, "Silver row lineage differs from the manifest",
                                   stage=config.STAGE_BIND)
        schema = FabricSchemaCatalog(self._spark).get_schema(snapshot.file_id)
        business = [col.casefold() for col in columns if not col.startswith(config.SYSTEM_COLUMN_PREFIX)]
        if schema is None or business != [col.casefold() for col in schema.column_names]:
            raise errors.GateError(errors.SOURCE_SCHEMA_MISMATCH, "Silver columns differ from the schema registry",
                                   stage=config.STAGE_BIND)
        return BoundSilver(scoped, schema.column_names, snapshot.row_count)


def bound_join(spark, profiles, plan, pins):
    catalogs = {file_id: PinnedSilverCatalog(spark, pin.request, pin.silver) for file_id, pin in pins.items()}

    def verify_profiles():
        for pin in pins.values():
            request = pin.request
            if profiles.get_profile_sha256(request.file_id, request.batch_id, request.source_schema_id) != pin.profile:
                raise errors.GateError(errors.TYPE_INFERENCE_CHANGED, "JOIN input type profile differs from its pin",
                                       stage=config.STAGE_GATE)

    def recheck():
        for catalog in catalogs.values():
            catalog.verify()
        verify_profiles()

    verify_profiles()
    joined, metrics = join_silver(plan, {file_id: catalog.read_verified() for file_id, catalog in catalogs.items()})
    return joined, metrics, recheck
