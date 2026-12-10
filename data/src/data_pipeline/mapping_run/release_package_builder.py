"""Assemble a ``mapping_release_package`` from a verified delivery inspection.

This is a pure function of the inspection result. It performs no I/O, grants no approval and
never fills a missing value: if the inspection still reports a blocker that only the delivery
can resolve, nothing is built. Approval stays outside: the produced package is only usable when an
AuthorizationProvider approves its exact ``sha256`` (DEV_FIXTURE for development data).
"""
from __future__ import annotations

import hashlib
import json
from typing import Any

from . import mapping_config as config

# Blockers that belong to the run, not to the delivery: the authorization provider and the
# Silver/DQ gates settle them at execution time.
EXTERNAL_BLOCKERS = frozenset({"RELEASE_AUTHORIZATION_REQUIRED", "SILVER_DQ_GATE_REQUIRED"})


class PackageBuildError(ValueError):
    """The inspection cannot be turned into a release package."""

    def __init__(self, code: str, detail: str = ""):
        super().__init__(f"{code}: {detail}" if detail else code)
        self.code = code


def build_release_package(inspection: dict[str, Any], *, mapping_release_id: str) -> dict[str, Any]:
    """Return ``{"package", "package_text", "package_sha256", "request_fields"}``.

    ``mapping_release_id`` is issued by the caller (the release authority); it is never derived.
    """
    if not isinstance(mapping_release_id, str) or not mapping_release_id.strip():
        raise PackageBuildError("RELEASE_ID_REQUIRED")
    if inspection.get("schema_version") != "maps-column-mapping-inspection-1" \
            or inspection.get("execution_allowed") is not False:
        raise PackageBuildError("INSPECTION_INVALID")
    open_blockers = sorted(set(inspection.get("blockers") or ()) - EXTERNAL_BLOCKERS)
    if open_blockers:
        raise PackageBuildError("DELIVERY_BLOCKED", ", ".join(open_blockers))
    rows, columns = inspection.get("source_to_target"), inspection.get("target_columns")
    profile, policies = inspection.get("type_inference_ref"), inspection.get("key_policies")
    if not rows or not columns or not isinstance(profile, dict) or not isinstance(policies, dict):
        raise PackageBuildError("INSPECTION_INCOMPLETE")

    tables: dict[str, list[dict[str, Any]]] = {}
    for column in columns:
        if column.get("engine_type") is None:  # defensive: the blocker above already covers it
            raise PackageBuildError("PHYSICAL_TYPE_POLICY_REQUIRED", column.get("target_column", ""))
        entry = {"name": column["target_column"], "type": column["engine_type"],
                 "nullable": column["nullable"] == "Y"}
        if column["key"] == "PK":
            entry["key_role"] = "PK"
        tables.setdefault(column["target_table"], []).append(entry)

    target = inspection["target_ref"]
    package = {
        "package_type": config.RELEASE_PACKAGE_TYPE,
        "plan_schema_version": config.SUPPORTED_PLAN_SCHEMA_VERSIONS[0],
        "mapping_release_id": mapping_release_id,
        "mapping_revision": inspection["mapping_revision"],
        "engine": {"min_engine_version": config.ENGINE_VERSION,
                   "transform_registry_version": config.TRANSFORM_REGISTRY_VERSION},
        "target_model": {
            "target_model_id": target["target_decision_id"],
            "revision": target["target_fingerprint"],
            "tables": [
                {"name": name, "columns": cols,
                 **({"key_policy": policies[name]} if name in policies else {})}
                for name, cols in tables.items()
            ],
        },
        "mapping_plan": {
            "source_schema_ref": inspection["source_schema_ref"],
            "type_inference_ref": profile,
            "source_to_target": rows,
            "validations": inspection.get("validations") or [],
        },
    }
    text = json.dumps(package, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    sha = hashlib.sha256(text.encode("utf-8")).hexdigest()
    request_fields = {
        "file_id": inspection["scope"]["file_id"], "batch_id": inspection["scope"]["batch_id"],
        "mapping_release_id": mapping_release_id, "mapping_revision": inspection["mapping_revision"],
        "target_model_id": package["target_model"]["target_model_id"],
        "target_model_revision": package["target_model"]["revision"],
        "source_schema_id": inspection["source_schema_ref"]["schema_id"],
        "source_schema_sha256": inspection["source_schema_ref"]["sha256"],
    }
    return {"package": package, "package_text": text, "package_sha256": sha,
            "request_fields": request_fields}
