"""Read-only bridge from the Stage 12 review delivery to engine-shaped mapping rows.

Neither a verified receipt nor this preview is execution authorization. No Spark, SQL,
network or writes are performed. The caller must supply the exact trusted scope and
receipt bytes, not select a latest folder.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any

from . import mapping_registry as registry

_HASH = re.compile(r"[0-9a-f]{64}")
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
_MAX_BYTES = 4 * 1024 * 1024
_BOUNDED_TEXT = re.compile(r"(VARCHAR2?|NVARCHAR)\(([1-9][0-9]{0,3})\)")
_SOURCE_LINK = ("sourceColumnId", "sourceColumn", "sourceDataType")
_TARGET_LINK = ("targetTableId", "targetTable", "targetColumnId", "targetColumn", "targetDataType")
# Generated primary keys. These field names and values are Fabric's proposal: no producer payload
# carrying GENERATE_ID has been checked against them.
RULE_TYPE_FIELD = "transferRule"  # on mappingRules[]
GENERATE_ID = "GENERATE_ID"  # rule type, and the keyPolicy strategy of the table that uses it


def _physical_type(physical: str) -> tuple[str | None, int | None]:
    """Resolve execution type without discarding reviewed design constraints.

    Length is measured in Spark characters; overflow is quarantined, not truncated.
    Fixed-width padding, byte-length semantics and exact decimals need separate support.
    """
    match = _BOUNDED_TEXT.fullmatch(physical)
    if match:
        length = int(match[2])
        limit = 8000 if match[1] == "VARCHAR" else 4000
        return ("STRING", length) if length <= limit else (None, None)
    aliases = {"TEXT": "STRING", "INTEGER": "INT", "BIGINT": "LONG", "BOOL": "BOOLEAN",
               "BIT": "BOOLEAN", "DATETIME": "TIMESTAMP"}
    engine_type = aliases.get(physical, physical)
    return (engine_type, None) if engine_type in registry.TARGET_TYPES else (None, None)


class DeliveryError(ValueError):
    """Invalid or inconsistent review delivery."""


def _require(condition: bool, code: str) -> None:
    if not condition:
        raise DeliveryError(code)


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        _require(key not in result, "duplicate_json_key")
        result[key] = value
    return result


def _invalid_constant(_: str) -> None:
    raise DeliveryError("invalid_json_constant")


def _read(data: bytes) -> dict[str, Any]:
    _require(isinstance(data, bytes) and 0 < len(data) <= _MAX_BYTES, "invalid_document_size")
    try:
        value = json.loads(data.decode("utf-8"), object_pairs_hook=_unique,
                           parse_constant=_invalid_constant)
    except (UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        raise DeliveryError("invalid_json") from exc
    _require(isinstance(value, dict), "invalid_document")
    return value


def _object(value: Any) -> dict[str, Any]:
    _require(isinstance(value, dict), "invalid_object")
    return value


def _array(value: Any) -> list[Any]:
    _require(isinstance(value, list), "invalid_array")
    return value


def _matches(value: Any, pattern: re.Pattern[str]) -> bool:
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _present(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


@dataclass(frozen=True)
class DeliveryScope:
    """Values resolved by the trusted caller; not copied from an untrusted receipt."""

    customer_id: str
    batch_id: str
    target_version: str
    target_decision_id: str
    mapping_revision: str
    file_id: str
    source_schema_id: str
    source_schema_sha256: str

    def object_keys(self) -> tuple[str, str, str]:
        _require(all(_matches(v, _ID) for v in (self.customer_id, self.batch_id,
                 self.target_version, self.target_decision_id, self.file_id,
                 self.source_schema_id)), "invalid_scope")
        _require(_matches(self.mapping_revision, _HASH) and
                 _matches(self.source_schema_sha256, _HASH), "invalid_scope_hash")
        root = f"customers/{self.customer_id}/projects/{self.batch_id}"
        suffix = f"{self.target_version}/{self.target_decision_id}/mapping-{self.mapping_revision}.json"
        return tuple(f"{root}/{folder}/{suffix}" for folder in
                     ("column_mapping_receipt", "column_mapping", "target_model"))


def inspect_delivery(scope: DeliveryScope, receipt_bytes: bytes, mapping_bytes: bytes,
                     target_bytes: bytes) -> dict[str, Any]:
    """Verify the producer contract and project only explicit, registry-compatible transforms.

    Returns an intentionally non-executable preview, never a release package. A supported
    transform can be shown in engine shape, but missing key policy, profile pin and release
    authority remain blockers. The trusted caller is responsible for fresh approval and
    receipt provenance; digest consistency does not authenticate the producer.
    """
    _, mapping_key, target_key = scope.object_keys()
    receipt, mapping, target = map(_read, (receipt_bytes, mapping_bytes, target_bytes))
    _require(receipt.get("schemaVersion") == "maps-column-mapping-delivery-receipt-1" and
             mapping.get("schemaVersion") == "maps-column-mapping-delivery-1" and
             target.get("schemaVersion") == "maps-target-model-delivery-2", "schema_version_mismatch")
    _require(all(d.get("executionAllowed") is False for d in (receipt, mapping, target)),
             "execution_flag_invalid")
    _require(receipt.get("objectKey") == mapping_key and receipt.get("targetModelObjectKey") == target_key,
             "receipt_key_mismatch")
    _require(receipt.get("sha256") == _digest(mapping_bytes) and
             receipt.get("targetModelSha256") == _digest(target_bytes), "receipt_digest_mismatch")
    target_ref = _object(mapping.get("targetRef"))
    mapping_ref = _object(mapping.get("mappingRef"))
    source = _object(mapping.get("source"))
    target_source = _object(target.get("mappingSource"))
    for d in (mapping, target):
        _require((d.get("customerId"), d.get("batchId")) == (scope.customer_id, scope.batch_id),
                 "delivery_scope_mismatch")
    for d in (receipt, target, target_ref):
        _require((d.get("targetVersion"), d.get("targetDecisionId")) ==
                 (scope.target_version, scope.target_decision_id), "target_reference_mismatch")
    for key in ("structureFingerprint", "targetFingerprint"):
        _require(_matches(target.get(key), _HASH) and target_ref.get(key) == target.get(key),
                 "target_fingerprint_mismatch")
    _require(target_ref.get("targetModelObjectKey") == target_key and
             target_ref.get("targetModelSha256") == _digest(target_bytes), "target_object_mismatch")
    _require(all(d.get("mappingRevision") == scope.mapping_revision for d in (receipt, target, mapping_ref)),
             "mapping_revision_mismatch")
    for key in ("mappingResultVersion", "mappingResultFingerprint"):
        _require(_present(target.get(key)) and mapping_ref.get(key) == target.get(key),
                 "mapping_result_mismatch")
    _require(mapping_ref.get("mappingReleaseId") is None and target_ref.get("targetModelId") is None,
             "unexpected_release_identity")
    _require((source.get("fileId"), source.get("sourceSchemaId"), source.get("sourceSchemaSha256")) ==
             (scope.file_id, scope.source_schema_id, scope.source_schema_sha256), "source_scope_mismatch")
    for a, b in (("fileId", "fileId"), ("sourceSchemaId", "schemaId"),
                 ("sourceSchemaSha256", "schemaHash"), ("sourceSchemaRevision", "schemaRevision"),
                 ("sourceSystem", "sourceSystem"), ("sourceTable", "sourceTable")):
        _require(_present(source.get(a)) and source.get(a) == target_source.get(b), "source_reference_mismatch")
    _require(mapping.get("linkKey") == "tableId+columnId" and mapping.get("linkScope") == "targetVersion",
             "link_contract_mismatch")
    # Producer-supplied fingerprint of the type-inference profile the draft relied on. Optional in
    # the contract, but when either document carries it both must carry the same valid value.
    profile_a, profile_b = source.get("typeProfileSha256"), target_source.get("typeProfileSha256")
    _require((profile_a is None) == (profile_b is None), "type_profile_incomplete")
    _require(profile_a is None or (_matches(profile_a, _HASH) and profile_a == profile_b),
             "type_profile_mismatch")
    type_profile = profile_a

    columns: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}
    table_names: set[str] = set()
    key_policies: dict[str, dict[str, str]] = {}
    for table in _array(target.get("tables")):
        table = _object(table)
        tid, name = table.get("tableId"), table.get("tableName")
        _require(_matches(tid, _NAME) and _matches(name, _NAME) and
                 name.casefold() not in table_names, "invalid_target_table")
        table_names.add(name.casefold())
        policy = table.get("keyPolicy")
        if policy is not None:
            policy = _object(policy)
            fields = {"strategy", "onDuplicateInBatch"}
            if policy.get("strategy") == GENERATE_ID and "prefix" in policy:
                fields.add("prefix")
            _require(set(policy) == fields and all(_present(policy[k]) for k in policy), "key_policy_invalid")
            key_policies[name] = {"strategy": policy["strategy"],
                                  "on_duplicate_in_batch": policy["onDuplicateInBatch"]}
            if "prefix" in policy:
                key_policies[name]["prefix"] = policy["prefix"]
        names: set[str] = set()
        for col in _array(table.get("columns")):
            col = _object(col)
            cid, cname = col.get("columnId"), col.get("columnName")
            _require(_present(cid) and _matches(cname, _NAME) and
                     (tid, cid) not in columns and cname.casefold() not in names, "invalid_target_column")
            _require(_present(col.get("dataType")) and col.get("key") in ("", "PK") and
                     col.get("nullable") in ("Y", "N") and
                     (col.get("key") != "PK" or col.get("nullable") == "N"), "invalid_target_metadata")
            names.add(cname.casefold())
            columns[(tid, cid)] = (name, col)
        _require(bool(names), "empty_target_table")
    _require(bool(columns), "empty_target_model")

    # Match every link to the existing authoritative review projection. Exclusions are
    # not converted into links; a dropped or additional link must fail verification.
    reviewed: dict[str, dict[str, Any]] = {}
    for rule in _array(target.get("mappingRules")):
        rule = _object(rule)
        rid = rule.get("approvalId")
        _require(_present(rid) and rid not in reviewed, "duplicate_review_id")
        _require(rule.get("migrationAction") in ("APPLY", "HOLD", "EXCLUDE"), "invalid_review_action")
        reviewed[rid] = rule
    expected = {rid for rid, rule in reviewed.items() if rule["migrationAction"] != "EXCLUDE"}
    seen: set[str] = set()
    destinations: set[tuple[str, str]] = set()
    rows: list[dict[str, Any]] = []
    blockers = ["RELEASE_AUTHORIZATION_REQUIRED", "KEY_POLICY_REQUIRED", "TYPE_PROFILE_REQUIRED",
                "SILVER_DQ_GATE_REQUIRED"]
    # Preserve original types even for unmapped nullable columns. The preview
    # exposes plan-shaped validations; it does not authorize or execute them.
    target_columns: list[dict[str, Any]] = []
    validations: list[dict[str, Any]] = []
    types: dict[tuple[str, str], str | None] = {}
    for key, (table, col) in columns.items():
        physical = col["dataType"]
        engine_type, max_length = _physical_type(physical)
        types[key] = engine_type
        target_columns.append({"target_table": table, "target_column": col["columnName"],
                               "physical_data_type": physical, "engine_type": engine_type,
                               "key": col["key"], "nullable": col["nullable"]})
        if engine_type is None:
            blockers.append("PHYSICAL_TYPE_POLICY_REQUIRED")
        if max_length is not None:
            args = {"max": max_length}
            _require(registry.validation_problem("max_length", args, "STRING") is None,
                     "physical_length_validation_invalid")
            validations.append({"target": f'{table}.{col["columnName"]}', "rule": "max_length",
                                "args": args, "on_fail": registry.ON_FAIL_QUARANTINE})
    for row in _array(mapping.get("mappings")):
        row = _object(row)
        rid = row.get("mappingId")
        _require(_present(rid) and rid in expected and rid not in seen, "mapping_id_mismatch")
        seen.add(rid)
        rule = reviewed[rid]
        declared = row.get("transform")
        declares_key = isinstance(declared, dict) and declared.get("operation") == registry.GENERATE_KEY
        # Only an approved (APPLY) generation rule may come without a Source link. HOLD and every
        # other row keep the ordinary link checks.
        generated = rule["migrationAction"] == "APPLY" and (rule.get(RULE_TYPE_FIELD) == GENERATE_ID
                                                            or declares_key)
        if generated:
            _require(rule.get(RULE_TYPE_FIELD) == GENERATE_ID and declares_key, "generated_key_rule_mismatch")
            _require(all(row.get(f) is None and rule.get(f) is None for f in _SOURCE_LINK),
                     "generated_key_source_forbidden")
        for field in _TARGET_LINK if generated else _SOURCE_LINK + _TARGET_LINK:
            _require(_present(row.get(field)) and row.get(field) == rule.get(field), "review_link_mismatch")
        key = (row["targetTableId"], row["targetColumnId"])
        _require(key in columns, "target_link_not_found")
        table, col = columns[key]
        _require((row["targetTable"], row["targetColumn"], row["targetDataType"]) ==
                 (table, col["columnName"], col["dataType"]), "target_link_mismatch")
        if key in destinations:
            blockers.append("DUPLICATE_TARGET_MAPPING")
        destinations.add(key)
        transform = _object(row.get("transform"))
        args = _object(transform.get("args"))
        _require(set(args) == {"sourceFormat", "constantValue", "valueMap", "codeGroupId"},
                 "transform_args_contract_mismatch")
        op = transform.get("operation")
        state = transform.get("argumentState")
        _require(state in ("provided", "unresolved"), "transform_state_invalid")
        engine_args: dict[str, Any] = {}
        if state == "unresolved":
            _require(op is None and all(v is None for v in args.values()), "unresolved_transform_invalid")
            blockers.append("TRANSFORM_ARGUMENTS_UNRESOLVED")
            continue
        policy = key_policies.get(table) or {}
        generated_target = col["key"] == "PK" and policy.get("strategy") == GENERATE_ID
        # The approved primary key, the table's key policy and the rule must all say "generate".
        _require(generated == generated_target, "generated_key_target_mismatch")
        if generated:
            _require(all(v is None for v in args.values()), "unsupported_transform_arguments")
            _require([c["columnName"] for t, c in columns.values() if t == table and c["key"] == "PK"]
                     == [col["columnName"]], "generated_key_target_mismatch")
            engine_args = {"key_id": f'{scope.customer_id}/{table}.{col["columnName"]}'}
            if "prefix" in policy:
                engine_args["prefix"] = policy["prefix"]
            _require(registry.transform_problem(op, engine_args) is None, "transform_args_invalid")
            engine_type = types[key]
            if engine_type is None:
                continue  # PHYSICAL_TYPE_POLICY_REQUIRED already recorded
            limit = _physical_type(col["dataType"])[1]
            if engine_type != "STRING":
                blockers.append("TRANSFORM_TYPE_MISMATCH")
            elif limit is not None and limit < registry.KEY_LENGTH:
                blockers.append("GENERATED_KEY_DOES_NOT_FIT")
            else:
                rows.append({"target_table": table, "target_column": col["columnName"],
                             "transform": {"op": op, "args": engine_args}})
            continue
        _require(rule["migrationAction"] == "APPLY" and
                 op in ("identity", "parse_date", "parse_timestamp", "parse_boolean", "cast"),
                 "transform_operation_invalid")
        _require(args["constantValue"] is None and args["codeGroupId"] is None,
                 "unsupported_transform_arguments")
        # valueMap is only meaningful for parse_boolean (explicit string -> true/false table).
        _require((args["valueMap"] is not None) == (op == "parse_boolean"), "unexpected_value_map")
        engine_type = types[key]
        if op in ("parse_date", "parse_timestamp"):
            engine_args["format"] = args["sourceFormat"]
        else:
            _require(args["sourceFormat"] is None, "unexpected_source_format")
            if op == "parse_boolean":
                engine_args["mapping"] = args["valueMap"]
            elif op == "cast":
                # The conversion type is the Target column's own engine type, never a producer
                # argument. Only numeric targets are convertible this way (no Spark boolean/date cast).
                if engine_type is None:
                    continue  # unsupported physical type: PHYSICAL_TYPE_POLICY_REQUIRED already recorded
                if engine_type not in registry.NUMERIC_TYPES:
                    blockers.append("TRANSFORM_TYPE_MISMATCH")
                    continue
                engine_args["to"] = engine_type
        _require(registry.transform_problem(op, engine_args) is None, "transform_args_invalid")
        if engine_type is None:
            continue
        if registry.TRANSFORMS[op].output_type(engine_args) != engine_type:
            blockers.append("TRANSFORM_TYPE_MISMATCH")
            continue
        rows.append({"target_table": table, "target_column": col["columnName"],
                     "source_column": row["sourceColumn"], "transform": {"op": op, "args": engine_args}})
    _require(seen == expected, "review_link_coverage_mismatch")
    ready_targets = {(r["target_table"], r["target_column"]) for r in rows}
    if any((table, col["columnName"]) not in ready_targets for table, col in columns.values()
           if col["nullable"] == "N" or col["key"] == "PK"):
        blockers.append("REQUIRED_TARGET_UNMAPPED")
    if type_profile is not None:
        blockers.remove("TYPE_PROFILE_REQUIRED")
    pk_tables = {table for table, col in columns.values() if col["key"] == "PK"}
    if pk_tables and pk_tables <= set(key_policies):
        blockers.remove("KEY_POLICY_REQUIRED")
    return {
        "schema_version": "maps-column-mapping-inspection-1",
        "execution_allowed": False,
        "target_version": scope.target_version,
        "mapping_revision": scope.mapping_revision,
        "mapping_result_version": target["mappingResultVersion"],
        "mapping_result_fingerprint": target["mappingResultFingerprint"],
        "source_schema_ref": {"schema_id": scope.source_schema_id, "sha256": scope.source_schema_sha256},
        "type_inference_ref": None if type_profile is None else {"type_profile_sha256": type_profile},
        "key_policies": key_policies,
        "target_ref": {"target_version": scope.target_version,
                       "target_decision_id": scope.target_decision_id,
                       "target_fingerprint": target["targetFingerprint"],
                       "structure_fingerprint": target["structureFingerprint"]},
        "scope": {"file_id": scope.file_id, "batch_id": scope.batch_id},
        "target_columns": target_columns,
        "validations": validations,
        "source_to_target": rows,
        "reviewed_link_count": len(seen),
        "blockers": sorted(set(blockers)),
    }
