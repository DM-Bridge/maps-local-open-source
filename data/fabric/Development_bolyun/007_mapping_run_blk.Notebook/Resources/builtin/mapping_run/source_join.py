"""Validate a reviewed star JOIN and namespace verified Silver columns by file and ordinal."""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any, Mapping
from uuid import UUID

from . import mapping_config as config
from . import mapping_errors as errors
from .mapping_contracts import ExecutionRequest

JOIN_SCHEMA_VERSION = "maps.source-join.v1"
JOIN_RELEASE_VERSION = "1.1"
_SHA256 = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True)
class JoinKey:
    name: str
    position: int


@dataclass(frozen=True)
class JoinEdge:
    reference_file_id: str
    base_key: JoinKey
    reference_key: JoinKey
    kind: str
    cardinality: str


@dataclass(frozen=True)
class JoinPlan:
    base_file_id: str
    edges: tuple[JoinEdge, ...]

    @property
    def file_ids(self) -> tuple[str, ...]:
        return (self.base_file_id, *(edge.reference_file_id for edge in self.edges))


def _fail(code: str, detail: str, metrics: dict | None = None):
    raise errors.GateError(code, detail, stage=config.STAGE_BIND, diagnostics=[metrics] if metrics else [])


def _file_id(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = UUID(value)
        return parsed.int != 0 and str(parsed) == value
    except ValueError:
        return False


def _key(raw: Any) -> JoinKey:
    if isinstance(raw, dict) and set(raw) == {"name", "position"}:
        name, position = raw["name"], raw["position"]
        if (type(position) is int and 1 <= position <= 64 and isinstance(name, str)
                and 1 <= len(name.encode("utf-16-le", errors="surrogatepass")) // 2 <= 256
                and name == name.strip() and not any(ord(c) < 32 or 127 <= ord(c) <= 159 for c in name)):
            return JoinKey(name, position)
    _fail(errors.SOURCE_JOIN_INVALID, "JOIN key must contain a valid schema column name and ordinal")


def parse_source_join(raw: Any, selected: set[str]) -> JoinPlan:
    """Read the shared camelCase design contract against the release's exact input set."""
    if (not isinstance(raw, dict) or set(raw) != {"schemaVersion", "baseFileId", "comparison", "edges"}
            or raw["schemaVersion"] != JOIN_SCHEMA_VERSION or raw["comparison"] != "exact"
            or not 2 <= len(selected) <= 32 or any(not _file_id(value) for value in selected)):
        _fail(errors.SOURCE_JOIN_INVALID, "unsupported JOIN schema, comparison or source count")
    base, edges = raw["baseFileId"], raw["edges"]
    if not _file_id(base) or base not in selected or not isinstance(edges, list) or len(edges) != len(selected) - 1:
        _fail(errors.SOURCE_JOIN_INVALID, "JOIN must connect every selected reference to one selected base")
    remaining = selected - {base}
    parsed = []
    for edge in edges:
        if (not isinstance(edge, dict)
                or set(edge) != {"referenceFileId", "baseKey", "referenceKey", "kind", "cardinality"}
                or not _file_id(edge["referenceFileId"]) or edge["referenceFileId"] not in remaining
                or edge["kind"] not in ("LEFT", "INNER") or edge["cardinality"] not in ("1:1", "N:1")):
            _fail(errors.SOURCE_JOIN_INVALID, "invalid or duplicate reference, JOIN type or cardinality")
        reference = edge["referenceFileId"]
        remaining.remove(reference)
        parsed.append(JoinEdge(reference, _key(edge["baseKey"]), _key(edge["referenceKey"]),
                               edge["kind"], edge["cardinality"]))
    return JoinPlan(base, tuple(parsed))


def source_column_alias(file_id: str, position: int) -> str:
    return f"source_{file_id.replace('-', '')}_{position}"


@dataclass(frozen=True)
class JoinInput:
    request: ExecutionRequest
    silver: dict
    profile: str


def release_sources(package: dict, request: ExecutionRequest) -> tuple[JoinPlan, dict[str, JoinInput]] | None:
    if "source_join" not in package and package.get("plan_schema_version") != JOIN_RELEASE_VERSION:
        return None
    raw = package.get("source_join")
    if (package.get("plan_schema_version") != JOIN_RELEASE_VERSION or not isinstance(raw, dict)
            or set(raw) != {"join", "inputs"} or not isinstance(raw["inputs"], list)
            or not 2 <= len(raw["inputs"]) <= 32):
        _fail(errors.SOURCE_JOIN_INVALID, "JOIN release requires a versioned plan and input pins")
    pins: dict[str, JoinInput] = {}
    for entry in raw["inputs"]:
        if not isinstance(entry, dict) or set(entry) != {"silver", "typeProfileSha256"}:
            _fail(errors.SOURCE_JOIN_INVALID, "invalid JOIN release input")
        silver, profile = entry["silver"], entry["typeProfileSha256"]
        if not isinstance(silver, dict) or not isinstance(profile, str) or not _SHA256.fullmatch(profile):
            _fail(errors.SOURCE_JOIN_INVALID, "invalid JOIN release input pin")
        guid = silver.get("fileId")
        if not _file_id(guid) or guid in pins or silver.get("batchId") != request.batch_id:
            _fail(errors.SOURCE_SCOPE_MISMATCH, "JOIN release contains a duplicate or out-of-scope input")
        evidence = {name: value for name, value in request.to_dict().items() if value is not None}
        for field, name in {
            "file_id": "fileId", "silver_snapshot_id": "silverSnapshotId", "source_schema_id": "sourceSchemaId",
            "source_schema_sha256": "sourceSchemaSha256", "source_schema_revision": "sourceRevision",
            "dq_run_id": "dqRunId", "dq_rule_revision": "dqRuleRevision",
        }.items():
            evidence[field] = silver.get(name)
        if (not isinstance(evidence["source_schema_sha256"], str)
                or not _SHA256.fullmatch(evidence["source_schema_sha256"])):
            _fail(errors.SOURCE_SCHEMA_MISMATCH, "JOIN release needs a valid source schema fingerprint")
        pinned = ExecutionRequest.from_mapping(evidence)
        pins[guid] = JoinInput(pinned, silver, profile)
    plan = parse_source_join(raw["join"], set(pins))
    if plan.base_file_id != request.file_id or pins[plan.base_file_id].request != request:
        _fail(errors.SOURCE_SCOPE_MISMATCH, "JOIN base differs from the approved execution request")
    return plan, pins


@dataclass(frozen=True)
class BoundSilver:
    frame: Any
    columns: tuple[str, ...]
    row_count: int


def _column(name: str):
    from pyspark.sql import functions as F

    return F.col("`" + name.replace("`", "``") + "`")


def _namespaced(source: BoundSilver, file_id: str, *, base: bool):
    business = tuple(name for name in source.frame.columns if not name.startswith(config.SYSTEM_COLUMN_PREFIX))
    if business != source.columns or len(set(name.casefold() for name in business)) != len(business):
        _fail(errors.SOURCE_SCHEMA_MISMATCH, "Silver columns differ from the pinned source schema")
    fields = [_column(name).alias(source_column_alias(file_id, position))
              for position, name in enumerate(business, 1)]
    if base:
        fields.extend(_column(name) for name in source.frame.columns if name.startswith(config.SYSTEM_COLUMN_PREFIX))
    return source.frame.select(*fields)


def _key_stats(frame: Any, key_alias: str) -> tuple[int, int]:
    from pyspark.sql import functions as F

    key = _column(key_alias)
    counts = frame.groupBy(key).agg(F.count(F.lit(1)).alias("key_rows"))
    row = counts.agg(
        F.coalesce(F.sum(F.when(key.isNull(), F.col("key_rows"))), F.lit(0)),
        F.count(F.when(key.isNotNull() & (F.col("key_rows") > 1), 1)),
    ).first()
    return row[0], row[1]


def join_silver(plan: JoinPlan, inputs: Mapping[str, BoundSilver]) -> tuple[Any, dict]:
    """Join pinned, scoped Silver frames with SQL NULL equality and aggregate-only diagnostics."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import DateType, IntegerType, LongType, ShortType, StringType

    if set(inputs) != set(plan.file_ids):
        _fail(errors.SOURCE_JOIN_INVALID, "JOIN inputs differ from the selected Silver manifest")
    base_input = inputs[plan.base_file_id]
    base = _namespaced(base_input, plan.base_file_id, base=True)
    joined = base
    input_count = base_input.row_count
    edge_metrics = []
    for edge in plan.edges:
        right_input = inputs[edge.reference_file_id]
        left_key, right_key = edge.base_key, edge.reference_key
        if (left_key.position > len(base_input.columns) or base_input.columns[left_key.position - 1] != left_key.name
                or right_key.position > len(right_input.columns)
                or right_input.columns[right_key.position - 1] != right_key.name):
            _fail(errors.SOURCE_SCHEMA_MISMATCH, "JOIN key differs from the pinned schema name or ordinal")
        left_alias = source_column_alias(plan.base_file_id, left_key.position)
        right_alias = source_column_alias(edge.reference_file_id, right_key.position)
        reference = _namespaced(right_input, edge.reference_file_id, base=False)
        left_type, right_type = base.schema[left_alias].dataType, reference.schema[right_alias].dataType
        if left_type != right_type or left_type not in (StringType(), ShortType(), IntegerType(), LongType(), DateType()):
            _fail(errors.SOURCE_JOIN_INVALID, "JOIN keys require the same supported exact-comparison type")
        base_nulls, base_duplicates = _key_stats(base, left_alias)
        ref_nulls, ref_duplicates = _key_stats(reference, right_alias)
        metrics = {"base_null_keys": base_nulls, "reference_null_keys": ref_nulls,
                   "base_duplicate_keys": base_duplicates, "reference_duplicate_keys": ref_duplicates,
                   "reference_rows": right_input.row_count, "kind": edge.kind, "cardinality": edge.cardinality}
        if ref_duplicates or (edge.cardinality == "1:1" and base_duplicates):
            _fail(errors.SOURCE_JOIN_CARDINALITY, "JOIN key uniqueness differs from the approved cardinality", metrics)

        with_reference = joined.join(reference, _column(left_alias) == _column(right_alias), "left")
        count, matched = with_reference.agg(F.count(F.lit(1)), F.count(_column(right_alias))).first()
        if count != input_count:
            _fail(errors.SOURCE_JOIN_CARDINALITY, "JOIN changed the input count before INNER filtering", metrics)
        output = matched if edge.kind == "INNER" else count
        edge_metrics.append({**metrics, "input_rows": input_count, "matched_rows": matched,
                             "unmatched_rows": count - matched, "output_rows": output})
        joined = with_reference.where(_column(right_alias).isNotNull()) if edge.kind == "INNER" else with_reference
        input_count = output
    return joined, {"base_rows": base_input.row_count, "joined_rows": input_count, "edges": edge_metrics}
