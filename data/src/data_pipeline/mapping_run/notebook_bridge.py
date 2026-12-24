"""Notebook entry points for release preparation and a single authorized execution."""
from __future__ import annotations

import json
import os
from uuid import UUID, uuid4

from . import mapping_config as config
from . import mapping_errors as errors
from .backend_authorization import BackendSqlAuthorizationProvider, notebook_client
from .column_mapping_delivery import DeliveryError
from .execution_intake import OneLakeDeliveryReader, prepare_join_release, prepare_release
from .gold_load import GoldLoadPipeline
from .mapping_catalog import FabricTypeProfileCatalog, read_snapshot
from .mapping_contracts import ExecutionRequest, build_authorization_provider
from .mapping_pipeline import MappingExecutionPipeline
from .release_package_builder import PackageBuildError
from .silver_binding import PinnedSilverCatalog, bound_join


def parse_request_json(request_json: str) -> dict:
    def unique_fields(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate request field")
            result[key] = value
        return result

    if not isinstance(request_json, str):
        raise errors.GateError(errors.REQUEST_INVALID, "request must be a JSON string", stage=config.STAGE_INTAKE)
    try:
        payload = json.loads(request_json, object_pairs_hook=unique_fields)
    except ValueError:
        raise errors.GateError(errors.REQUEST_INVALID, "invalid request JSON", stage=config.STAGE_INTAKE) from None
    ExecutionRequest.from_mapping(payload)
    return payload


def _require_fixture_opt_in(environment: str) -> None:
    # Keep fixture execution explicitly opt-in through trusted environment configuration.
    # Never set this flag on a workspace containing customer data.
    if (os.environ.get("MAPS_EXECUTION_ALLOW_DEV_FIXTURE") != "true"
            or os.environ.get("MAPS_EXECUTION_ENVIRONMENT") not in ("dev", "local")
            or environment != os.environ.get("MAPS_EXECUTION_ENVIRONMENT")):
        raise errors.GateError(errors.AUTHORIZATION_UNAVAILABLE, "fixture execution is disabled", stage=config.STAGE_GATE)


def _require_dispatch_id(claimed) -> str:
    dispatch_id = claimed.get("dispatchId") if isinstance(claimed, dict) else None
    try:
        valid = isinstance(dispatch_id, str) and str(UUID(dispatch_id)) == dispatch_id and UUID(dispatch_id).int != 0
    except ValueError:
        valid = False
    if not valid:
        raise errors.GateError(errors.AUTHORIZATION_UNAVAILABLE, "invalid SQL dispatch reference", stage=config.STAGE_GATE)
    return dispatch_id


def run_gold_load_job(spark, notebookutils, *, request_json: str, mapping_run_id: str, authorization_mode: str,
                      pipeline_run_id: str, environment: str = "", fixture_package_uri: str = "",
                      fixture_package_sha256: str = "") -> dict:
    """Load one mapping run's candidate rows into Gold under its own claim and approval checks.

    The backend actions are separate from the mapping run's (``gold-load/...``), so a mapping
    completion is never reported or read as a Gold load completion.
    """
    if authorization_mode == "DEV_FIXTURE":
        _require_fixture_opt_in(environment)
        payload = parse_request_json(request_json)
        provider = build_authorization_provider("DEV_FIXTURE", environment=environment,
            fixture_package_uri=fixture_package_uri, fixture_package_sha256=fixture_package_sha256)
        return GoldLoadPipeline(spark, authorization_provider=provider).run(
            payload, mapping_run_id, pipeline_run_id=pipeline_run_id)
    if authorization_mode != "SQL" or any((environment, fixture_package_uri, fixture_package_sha256)):
        raise errors.GateError(errors.AUTHORIZATION_UNAVAILABLE, "SQL authorization is required", stage=config.STAGE_GATE)
    supplied = parse_request_json(request_json)
    request = ExecutionRequest.from_mapping(supplied)
    try:
        valid_run = str(UUID(mapping_run_id)) == mapping_run_id
    except (TypeError, ValueError, AttributeError):
        valid_run = False
    if not valid_run:
        raise errors.GateError(errors.REQUEST_INVALID, "mapping_run_id must be a mapping run UUID",
                               stage=config.STAGE_INTAKE)
    client = notebook_client(notebookutils, request.batch_id, request.mapping_release_id)
    return run_authorized_gold_load(spark, client, os.environ["MAPS_EXECUTION_ONELAKE_ROOT"], supplied, mapping_run_id,
                                    pipeline_run_id=pipeline_run_id)


# 2026-12-21(월) [로컬 worker도 같은 claim · 승인 · 완료 절차로 골드를 적재하려고] 노트북 전용 클라이언트 생성과 적재 본문을 분리
def run_authorized_gold_load(spark, client, root, supplied, mapping_run_id, *, pipeline_run_id, local_reader=None):
    request = ExecutionRequest.from_mapping(supplied)
    claim_id = str(uuid4())
    claimed = client.call("gold-load/claim", {"claimId": claim_id, "mappingRunId": mapping_run_id,
                                              "request": supplied})
    identity = {"dispatchId": _require_dispatch_id(claimed), "claimId": claim_id, "mappingRunId": mapping_run_id}
    try:
        if claimed["request"] != supplied or claimed["mappingRunId"] != mapping_run_id:
            raise DeliveryError("release_request_mismatch")
        # The Silver and type-profile pins are not re-checked: they gated the mapping run, whose stored
        # candidate rows are what gets loaded. Approval is re-read before every Gold write.
        sql = BackendSqlAuthorizationProvider(
            client, dispatch_id=identity["dispatchId"], claim_id=claim_id, root=root,
            customer_id=claimed["customerId"], check_current=lambda: None,
            action="gold-load/authorization", extra_identity={"mappingRunId": mapping_run_id},
            **({"local": True} if local_reader is not None else {}))
        provider = build_authorization_provider("SQL", sql_provider=sql)
        result = GoldLoadPipeline(spark, authorization_provider=provider,
                                  **({"package_reader": local_reader} if local_reader is not None else {})).run(
            supplied, mapping_run_id, pipeline_run_id=pipeline_run_id)
    except Exception as exc:
        code = exc.code if isinstance(exc, errors.MappingError) else "gold_load_unavailable"
        client.call("gold-load/completion", {**identity, "status": "FAILED", "code": code})
        raise
    client.call("gold-load/completion", {**identity, "status": result.get("result_status", result["status"])})
    # The pipeline passes these to Target_Export. The customer id is the one the claim returned.
    return {**result, "customer_id": claimed["customerId"], "batch_id": request.batch_id}


def _prepare_payload(spark, root: str, supplied: dict, payload: dict, local_reader=None) -> dict:
    try:
        request = ExecutionRequest.from_mapping(payload["request"])
        if payload["request"] != supplied:
            raise DeliveryError("release_request_mismatch")
        profiles = FabricTypeProfileCatalog(spark)
        reader = local_reader or OneLakeDeliveryReader(spark, root)
        if "multiSource" in payload["delivery"]:
            def bind(plan, pins):
                frame, _, _ = bound_join(spark, profiles, plan, pins)
                return frame.columns

            result = prepare_join_release(payload, reader.read_bytes, bind)
        else:
            silver = PinnedSilverCatalog(spark, request, payload["silver"])
            columns = (read_snapshot(spark, silver.verify()).columns if local_reader is not None
                       else silver.verify_readable_columns())
            if local_reader is not None and not {config.FILE_ID_COLUMN, config.BATCH_ID_COLUMN, config.DQ_RUN_ID_COLUMN} <= set(columns):
                raise DeliveryError("silver_lineage_columns_missing")
            profile = profiles.get_profile_sha256(request.file_id, request.batch_id, request.source_schema_id)
            result = prepare_release(payload, reader.read_bytes, profile, columns)
    except DeliveryError as exc:
        result = {"blockers": [str(exc)]}
    except (errors.MappingError, PackageBuildError) as exc:
        result = {"blockers": [exc.code]}
    except Exception:
        result = {"blockers": ["release_preparation_unavailable"]}
    return result


def run_job(spark, notebookutils, *, request_json: str, authorization_mode: str,
            pipeline_run_id: str, environment: str = "", fixture_package_uri: str = "",
            fixture_package_sha256: str = "") -> dict:
    if authorization_mode == "DEV_FIXTURE":
        _require_fixture_opt_in(environment)
        payload = parse_request_json(request_json)
        provider = build_authorization_provider("DEV_FIXTURE", environment=environment,
            fixture_package_uri=fixture_package_uri, fixture_package_sha256=fixture_package_sha256)
        return MappingExecutionPipeline(spark, authorization_provider=provider).run(payload, pipeline_run_id=pipeline_run_id)
    if authorization_mode not in ("SQL", "SQL_PREPARE") or any((environment, fixture_package_uri, fixture_package_sha256)):
        raise errors.GateError(errors.AUTHORIZATION_UNAVAILABLE, "SQL authorization is required", stage=config.STAGE_GATE)
    supplied = parse_request_json(request_json)
    request = ExecutionRequest.from_mapping(supplied)
    batch_id, release_id = request.batch_id, request.mapping_release_id
    client = notebook_client(notebookutils, batch_id, release_id)
    root = os.environ["MAPS_EXECUTION_ONELAKE_ROOT"]
    if authorization_mode == "SQL_PREPARE":
        payload = client.call("preparation")
        result = _prepare_payload(spark, root, supplied, payload)
        client.call("preparation", result)
        return {"status": "BLOCKED", "blockers": result["blockers"]} if "blockers" in result else {"status": "PREPARED"}

    return run_authorized_mapping(spark, client, root, supplied, pipeline_run_id=pipeline_run_id)


def run_authorized_mapping(spark, client, root, supplied, *, pipeline_run_id, local_reader=None):
    request = ExecutionRequest.from_mapping(supplied)
    release_id = request.mapping_release_id

    claim_id = str(uuid4())
    claimed = client.call("claim", {"claimId": claim_id, "request": supplied})
    dispatch_id = _require_dispatch_id(claimed)
    identity = {"dispatchId": dispatch_id, "claimId": claim_id}
    try:
        request = ExecutionRequest.from_mapping(claimed["request"])
        if claimed["request"] != supplied:
            raise DeliveryError("release_request_mismatch")
        preparation = claimed.get("preparation")
        if preparation is not None:
            if (not isinstance(preparation, dict) or preparation.get("request") != supplied
                    or preparation.get("silver") != claimed["silver"]
                    or preparation.get("releaseId") != release_id):
                raise DeliveryError("release_request_mismatch")
            # The same claimed pipeline run prepares the package before requesting write authorization.
            prepared = (_prepare_payload(spark, root, supplied, preparation) if local_reader is None
                        else _prepare_payload(spark, root, supplied, preparation, local_reader))
            if client.call("preparation", {**prepared, **identity}) is not None:
                raise errors.GateError(errors.AUTHORIZATION_UNAVAILABLE,
                                       "invalid preparation acknowledgement", stage=config.STAGE_GATE)
            if "blockers" in prepared:
                raise errors.GateError(errors.EXECUTION_NOT_PERMITTED,
                                       "release preparation blocked execution", stage=config.STAGE_GATE)
        silver = PinnedSilverCatalog(spark, request, claimed["silver"])
        if local_reader is None:
            silver.verify_readable_columns()
        profiles = FabricTypeProfileCatalog(spark)

        def check_current():
            silver.verify()
            actual = profiles.get_profile_sha256(request.file_id, request.batch_id, request.source_schema_id)
            if actual is None or actual != claimed["typeProfileSha256"]:
                raise errors.GateError(errors.TYPE_INFERENCE_CHANGED, "current type profile differs from the execution pin",
                                       stage=config.STAGE_GATE)

        sql = BackendSqlAuthorizationProvider(client, dispatch_id=dispatch_id, claim_id=claim_id,
                                              root=root, customer_id=claimed["customerId"], check_current=check_current,
                                              **({"local": True} if local_reader is not None else {}))
        provider = build_authorization_provider("SQL", sql_provider=sql)
        result = MappingExecutionPipeline(spark, authorization_provider=provider, snapshot_catalog=silver,
                                          type_profile_catalog=profiles,
                                          **({"package_reader": local_reader, "project_silver_columns": True}
                                             if local_reader is not None else {})).run(
            claimed["request"], pipeline_run_id=pipeline_run_id)
    except Exception as exc:
        code = exc.code if isinstance(exc, errors.MappingError) else "mapping_execution_unavailable"
        try:
            client.call("completion", {**identity, "status": "FAILED", "code": code})
        except Exception as report_error:
            # Preserve the original mapping error even when the failure report cannot be delivered.
            print(f"[MAPPING_RUN] Failure report unavailable: {type(report_error).__name__}")
        raise
    status = result.get("result_status", result["status"])
    # The Gold load button names this run, so the backend has to receive its id here.
    counts = ({"joinBaseRows": result["join"]["base_rows"], "joinOutputRows": result["join"]["joined_rows"]}
              if "join" in result else {})
    client.call("completion", {**identity, "status": status, "mappingRunId": result["mapping_run_id"], **counts})
    return result
