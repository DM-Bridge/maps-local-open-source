"""Bind immutable Stage 12 delivery references to the engine's current Silver input."""
from __future__ import annotations

import hashlib
import json
from typing import Callable

from .backend_authorization import delivery_root
from .column_mapping_delivery import DeliveryError, DeliveryScope, inspect_delivery, _read
from . import mapping_config as config
from .mapping_contracts import ExecutionRequest
from .mapping_plan import check_package_references, prepare_plan
from .release_package_builder import EXTERNAL_BLOCKERS, build_release_package
from .source_join import JOIN_RELEASE_VERSION, release_sources


def _delivery_documents(payload: dict, read_bytes: Callable[[str], bytes]):
    d = payload["delivery"]
    scope = DeliveryScope(customer_id=d["customerId"], batch_id=d["batchId"], file_id=d["fileId"],
                          target_version=d["targetVersion"], target_decision_id=d["targetDecisionId"],
                          mapping_revision=d["mappingRevision"], source_schema_id=d["sourceSchemaId"],
                          source_schema_sha256=d["sourceSchemaSha256"])
    receipt_key, mapping_key, model_key = scope.object_keys()
    if (receipt_key, mapping_key, model_key) != (d["columnMappingReceiptObjectKey"],
                                                 d["columnMappingObjectKey"], d["targetModelObjectKey"]):
        raise DeliveryError("delivery_object_key_mismatch")

    receipt, mapping, model = (read_bytes(key) for key in (receipt_key, mapping_key, model_key))
    for raw, expected, code in (
        (receipt, d["columnMappingReceiptSha256"], "receipt_object_sha256_mismatch"),
        (mapping, d["columnMappingSha256"], "mapping_object_sha256_mismatch"),
        (model, d["targetModelSha256"], "target_object_sha256_mismatch"),
    ):
        if hashlib.sha256(raw).hexdigest() != expected:
            raise DeliveryError(code)
    return scope, receipt, mapping, model


def prepare_release(payload: dict, read_bytes: Callable[[str], bytes],
                    profile: str | None, columns: list[str]) -> dict:
    d = payload["delivery"]
    request = ExecutionRequest.from_mapping(payload["request"])
    scope, receipt, mapping, model = _delivery_documents(payload, read_bytes)
    inspection = inspect_delivery(scope, receipt, mapping, model)
    target = inspection["target_ref"]
    if (target["target_fingerprint"], target["structure_fingerprint"]) != (
            d["targetFingerprint"], d["structureFingerprint"]):
        raise DeliveryError("target_fingerprint_mismatch")
    if inspection["mapping_result_version"] != d["mappingResultVersion"]:
        raise DeliveryError("mapping_result_version_mismatch")
    if inspection["mapping_result_fingerprint"] != d["mappingResultFingerprint"]:
        raise DeliveryError("mapping_result_fingerprint_mismatch")
    if profile is None or (inspection.get("type_inference_ref") or {}).get("type_profile_sha256") != profile \
            or profile != d["typeProfileSha256"]:
        raise DeliveryError("type_profile_mismatch")

    blockers = sorted(set(inspection["blockers"]) - EXTERNAL_BLOCKERS)
    if blockers:
        return {"blockers": blockers}
    built = build_release_package(inspection, mapping_release_id=payload["releaseId"])
    if any(getattr(request, key) != value for key, value in built["request_fields"].items()):
        raise DeliveryError("release_request_mismatch")
    prepare_plan(built["package"], columns, built["package_sha256"])
    return {"packageText": built["package_text"], "packageSha256": built["package_sha256"]}


def prepare_join_release(payload: dict, read_bytes: Callable[[str], bytes], bind) -> dict:
    d = payload["delivery"]
    request = ExecutionRequest.from_mapping(payload["request"])
    _, receipt_bytes, mapping_bytes, model_bytes = _delivery_documents(payload, read_bytes)
    receipt, mapping, model = (_read(raw) for raw in (receipt_bytes, mapping_bytes, model_bytes))
    documents = (
        (model, "maps-multi-source-target-model-1"), (mapping, "maps-multi-source-column-mapping-1"),
        (receipt, "maps-multi-source-delivery-receipt-1"),
    )
    if any(doc.get("schemaVersion") != version or doc.get("executionAllowed") is not False
           or doc.get("mappingRevision") != d["mappingRevision"] for doc, version in documents):
        raise DeliveryError("join_delivery_version_invalid")
    scope = {"customerId": d["customerId"], "batchId": d["batchId"], "targetVersion": d["targetVersion"],
             "targetDecisionId": d["targetDecisionId"], "targetFingerprint": d["targetFingerprint"]}
    if (any(doc.get(key) != value for doc in (model, mapping) for key, value in scope.items())
            or model.get("structureFingerprint") != d["structureFingerprint"]
            or mapping.get("resultFingerprint") != d["mappingResultFingerprint"]
            or mapping.get("targetModelSha256") != d["targetModelSha256"]
            or receipt.get("targetModelSha256") != d["targetModelSha256"]
            or receipt.get("targetModelObjectKey") != d["targetModelObjectKey"]
            or receipt.get("objectKey") != d["columnMappingObjectKey"]
            or receipt.get("sha256") != d["columnMappingSha256"]
            or mapping.get("sourceJoin") != d["multiSource"]):
        raise DeliveryError("join_delivery_scope_mismatch")
    package = {
        "package_type": config.RELEASE_PACKAGE_TYPE,
        "plan_schema_version": JOIN_RELEASE_VERSION,
        "mapping_release_id": payload["releaseId"],
        "mapping_revision": d["mappingRevision"],
        "engine": {"min_engine_version": config.ENGINE_VERSION,
                   "transform_registry_version": config.TRANSFORM_REGISTRY_VERSION},
        "target_model": {"target_model_id": d["targetDecisionId"], "revision": d["targetFingerprint"],
                         "tables": [model["table"]]},
        "mapping_plan": {
            "source_schema_ref": {"schema_id": d["sourceSchemaId"], "sha256": d["sourceSchemaSha256"]},
            "type_inference_ref": {"type_profile_sha256": d["typeProfileSha256"]},
            "source_to_target": mapping["sourceToTarget"], "validations": mapping["validations"],
        },
        "source_join": mapping["sourceJoin"],
    }
    check_package_references(package, request)
    plan, pins = release_sources(package, request)
    if pins[plan.base_file_id].silver != payload["silver"] or pins[plan.base_file_id].profile != d["typeProfileSha256"]:
        raise DeliveryError("join_base_pin_mismatch")
    columns = bind(plan, pins)
    text = json.dumps(package, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    prepare_plan(package, columns, sha)
    return {"packageText": text, "packageSha256": sha}


class OneLakeDeliveryReader:
    def __init__(self, spark, root: str):
        self._spark = spark
        self._root = delivery_root(root)

    def read_bytes(self, key: str) -> bytes:
        # Caller uses DeliveryScope.object_keys(), so the path is one exact object within the configured root.
        try:
            rows = (self._spark.read.format("binaryFile").load(f"{self._root}/{key}")
                    .where("length <= 4194304").select("content").take(2))
        except Exception:
            raise DeliveryError("delivery_object_unreadable") from None
        if len(rows) != 1 or rows[0][0] is None:
            raise DeliveryError("delivery_object_missing_or_oversize")
        return bytes(rows[0][0])
