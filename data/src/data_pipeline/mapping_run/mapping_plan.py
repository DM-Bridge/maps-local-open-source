"""Release package parsing, Source binding, static plan validation and dependency ordering.

Everything here is pure Python (no Spark, no I/O) so the checks that must stop a run before any
Gold write can be reviewed and exercised without a cluster. All problems found are reported
together as diagnostics; the first one supplies the run's error code.

Engine-side package contract (``plan_schema_version`` 1.0) is described in ``docs/mapping-run.md``.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field, replace
from typing import Any, Optional

from . import mapping_config as config
from . import mapping_errors as errors
from . import mapping_registry as registry
from .mapping_contracts import ExecutionRequest
from .source_join import JOIN_RELEASE_VERSION

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
KEY_STRATEGY_FROM_SOURCE = "FROM_SOURCE"
KEY_STRATEGY_GENERATE_ID = "GENERATE_ID"
KEY_STRATEGIES = (KEY_STRATEGY_FROM_SOURCE, KEY_STRATEGY_GENERATE_ID)
DUPLICATE_POLICY_QUARANTINE_ALL = "QUARANTINE_ALL"
RESOLUTION_OP = "resolve_target_key"


# --------------------------------------------------------------------------------------
# Compiled plan
# --------------------------------------------------------------------------------------

@dataclass(frozen=True)
class ColumnDef:
    name: str
    type: str
    nullable: bool
    is_pk: bool
    is_required: bool


@dataclass(frozen=True)
class ColumnMapping:
    target_column: str
    source_column: str  # as written in the plan
    silver_column: str  # bound physical Silver column
    op: str
    args: dict[str, Any]
    target_type: str


@dataclass(frozen=True)
class RuleSpec:
    rule_id: str
    table: str
    column: str
    rule: str
    args: dict[str, Any]
    on_fail: str
    error_code: str


@dataclass(frozen=True)
class ForeignKey:
    child_column: str
    parent_table: str
    parent_column: str
    on_fail: str
    rule_id: str


@dataclass(frozen=True)
class TablePlan:
    name: str
    columns: tuple[ColumnDef, ...]
    pk: tuple[str, ...]
    mappings: tuple[ColumnMapping, ...]
    rules: tuple[RuleSpec, ...]
    foreign_keys: tuple[ForeignKey, ...]


@dataclass(frozen=True)
class ExecutionPlan:
    mapping_release_id: str
    mapping_revision: str
    target_model_id: str
    target_model_revision: str
    package_sha256: str
    load_order: tuple[str, ...]
    tables: dict[str, TablePlan]
    silver_columns: tuple[str, ...]  # business columns bound at least once (for the quarantine snapshot)


@dataclass
class _Problems:
    stage: str
    items: list[dict[str, str]] = field(default_factory=list)

    def add(self, code: str, detail: str) -> None:
        self.items.append({"code": code, "detail": detail})

    def raise_if_any(self) -> None:
        if self.items:
            first = self.items[0]
            summary = f"{len(self.items)} plan problem(s); first: {first['detail']}"
            raise errors.PlanError(first["code"], summary, stage=self.stage, diagnostics=list(self.items))


# --------------------------------------------------------------------------------------
# Package loading and reference checks (gate-side)
# --------------------------------------------------------------------------------------

def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def load_package(text: str, expected_sha256: str) -> dict[str, Any]:
    """Verify the digest of the exact package text, then parse it."""
    if sha256_text(text) != expected_sha256:
        raise errors.GateError(errors.RELEASE_PACKAGE_DIGEST_MISMATCH,
                               "release package digest does not match the approved digest",
                               stage=config.STAGE_LOAD_RELEASE)
    try:
        package = json.loads(text)
    except ValueError as exc:
        raise errors.GateError(errors.RELEASE_PACKAGE_UNREADABLE, "release package is not valid JSON",
                               stage=config.STAGE_LOAD_RELEASE) from exc
    if not isinstance(package, dict) or package.get("package_type") != config.RELEASE_PACKAGE_TYPE:
        raise errors.GateError(errors.RELEASE_PACKAGE_UNREADABLE,
                               f"package_type must be '{config.RELEASE_PACKAGE_TYPE}'",
                               stage=config.STAGE_LOAD_RELEASE)
    return package


def check_package_references(package: dict[str, Any], request: ExecutionRequest) -> None:
    """The package must describe exactly the release, Target revision and Source schema requested."""
    model = package.get("target_model") if isinstance(package.get("target_model"), dict) else {}
    plan = package.get("mapping_plan") if isinstance(package.get("mapping_plan"), dict) else {}
    ref = plan.get("source_schema_ref") if isinstance(plan.get("source_schema_ref"), dict) else {}
    pairs = {
        "mapping_release_id": (package.get("mapping_release_id"), request.mapping_release_id),
        "mapping_revision": (package.get("mapping_revision"), request.mapping_revision),
        "target_model_id": (model.get("target_model_id"), request.target_model_id),
        "target_model_revision": (model.get("revision"), request.target_model_revision),
        "source_schema_id": (ref.get("schema_id"), request.source_schema_id),
        "source_schema_sha256": (ref.get("sha256"), request.source_schema_sha256),
    }
    mismatched = [name for name, (actual, wanted) in pairs.items() if actual != wanted]
    if mismatched:
        code = (errors.SOURCE_SCHEMA_MISMATCH if all(n.startswith("source_schema") for n in mismatched)
                else errors.RELEASE_REFERENCE_MISMATCH)
        raise errors.GateError(code, "package differs from the request in: " + ", ".join(mismatched),
                               stage=config.STAGE_LOAD_RELEASE)


def type_inference_ref(package: dict[str, Any]) -> tuple[Optional[str], str]:
    """The type-profile evidence the approved plan says the AI drafted against.

    ``type_profile_sha256`` is required: the fingerprint the AI side computed from the profile it
    read. ``type_inference_run_id`` is OPTIONAL and unverified: no producer issues such an id today
    (``file_type_inference`` has none), so it is only carried through for audit when present.
    """
    ref = (package.get("mapping_plan") or {}).get("type_inference_ref")
    profile = ref.get("type_profile_sha256") if isinstance(ref, dict) else None
    run_id = ref.get("type_inference_run_id") if isinstance(ref, dict) else None
    if not (isinstance(profile, str) and profile.strip()):
        raise errors.PlanError(errors.TYPE_INFERENCE_REF_MISSING,
                               "mapping_plan.type_inference_ref.type_profile_sha256 is required",
                               stage=config.STAGE_LOAD_RELEASE)
    return (run_id if isinstance(run_id, str) and run_id.strip() else None), profile


# --------------------------------------------------------------------------------------
# Step 6: bind Source columns to the Silver schema (all-or-nothing)
# --------------------------------------------------------------------------------------

def bind_source_columns(package: dict[str, Any], silver_columns: list[str]) -> dict[str, str]:
    """Map every plan ``source_column`` to exactly one Silver business column."""
    problems = _Problems(config.STAGE_BIND)
    for needed in (config.RECORD_ID_COLUMN, config.FILE_ID_COLUMN, config.BATCH_ID_COLUMN):
        if needed not in silver_columns:
            code = errors.SOURCE_RECORD_ID_MISSING if needed == config.RECORD_ID_COLUMN \
                else errors.SOURCE_COLUMN_NOT_FOUND
            problems.add(code, f"Silver is missing technical column {needed}")
    business = [c for c in silver_columns if not c.startswith(config.SYSTEM_COLUMN_PREFIX)]
    bound: dict[str, str] = {}
    rows = (package.get("mapping_plan") or {}).get("source_to_target")
    names = sorted({row.get("source_column") for row in rows or [] if isinstance(row, dict)
                    and isinstance(row.get("source_column"), str)})
    for name in names:
        if name.startswith(config.SYSTEM_COLUMN_PREFIX):
            problems.add(errors.SOURCE_COLUMN_NOT_FOUND,
                         f"source column '{name}' is a reserved technical column")
            continue
        exact = [c for c in business if c == name]
        folded = [c for c in business if c.casefold() == name.casefold()]
        if len(exact) == 1:
            bound[name] = exact[0]
        elif len(folded) == 1:
            bound[name] = folded[0]
        elif len(folded) > 1:
            problems.add(errors.SOURCE_COLUMN_AMBIGUOUS,
                         f"source column '{name}' matches {len(folded)} Silver columns")
        else:
            problems.add(errors.SOURCE_COLUMN_NOT_FOUND, f"source column '{name}' not found in Silver")
    problems.raise_if_any()
    return bound


# --------------------------------------------------------------------------------------
# Step 7-8: static validation and dependency order
# --------------------------------------------------------------------------------------

def _parse_version(text: Any) -> Optional[tuple[int, ...]]:
    if not isinstance(text, str) or not re.fullmatch(r"\d+(\.\d+){0,2}", text):
        return None
    return tuple(int(part) for part in text.split("."))


def _ref(text: Any) -> Optional[tuple[str, str]]:
    if not isinstance(text, str) or text.count(".") != 1:
        return None
    table, column = text.split(".")
    if not _IDENTIFIER.match(table) or not _IDENTIFIER.match(column):
        return None
    return table, column


def topological_order(tables: list[str], edges: list[tuple[str, str]]) -> tuple[list[str], list[str]]:
    """Kahn's algorithm, ties broken by name. Returns ``(order, remaining_in_cycle)``."""
    indegree = {name: 0 for name in tables}
    children: dict[str, list[str]] = {name: [] for name in tables}
    for parent, child in set(edges):
        children[parent].append(child)
        indegree[child] += 1
    ready = sorted(name for name, degree in indegree.items() if degree == 0)
    order: list[str] = []
    while ready:
        current = ready.pop(0)
        order.append(current)
        for child in sorted(children[current]):
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
        ready.sort()
    return order, sorted(name for name in tables if name not in order)


def validate_plan(package: dict[str, Any], bound: dict[str, str]) -> ExecutionPlan:
    """Check the whole plan against the Target model and registry; raise with every problem found."""
    problems = _Problems(config.STAGE_PLAN_VALIDATE)

    if package.get("plan_schema_version") not in config.SUPPORTED_PLAN_SCHEMA_VERSIONS:
        problems.add(errors.PLAN_SCHEMA_UNSUPPORTED,
                     f"plan_schema_version must be one of {list(config.SUPPORTED_PLAN_SCHEMA_VERSIONS)}")
    joined = package.get("plan_schema_version") == JOIN_RELEASE_VERSION
    if joined != ("source_join" in package):
        problems.add(errors.PLAN_SCHEMA_UNSUPPORTED, "JOIN input requires the JOIN release schema")
    engine_block = package.get("engine") if isinstance(package.get("engine"), dict) else {}
    minimum = _parse_version(engine_block.get("min_engine_version"))
    if minimum is None or minimum > _parse_version(config.ENGINE_VERSION):
        problems.add(errors.ENGINE_VERSION_INCOMPATIBLE,
                     f"package requires engine >= {engine_block.get('min_engine_version')!r}; "
                     f"engine is {config.ENGINE_VERSION}")
    if engine_block.get("transform_registry_version") != config.TRANSFORM_REGISTRY_VERSION:
        problems.add(errors.REGISTRY_VERSION_MISMATCH,
                     f"package targets registry {engine_block.get('transform_registry_version')!r}; "
                     f"engine registry is {config.TRANSFORM_REGISTRY_VERSION}")
    # Without a readable structure nothing below is meaningful.
    model = package.get("target_model")
    if joined and isinstance(model, dict) and (
            not isinstance(model.get("tables"), list) or len(model["tables"]) != 1):
        problems.add(errors.PLAN_MALFORMED, "JOIN release must have one target table")
    plan = package.get("mapping_plan")
    if not isinstance(model, dict) or not isinstance(model.get("tables"), list) or not isinstance(plan, dict):
        problems.add(errors.PLAN_MALFORMED, "target_model.tables and mapping_plan are required objects")
        problems.raise_if_any()

    # ---- Target tables, columns, key policy ----
    table_defs: dict[str, dict[str, ColumnDef]] = {}
    table_pk: dict[str, tuple[str, ...]] = {}
    generated_keys: dict[str, dict[str, Any]] = {}  # table -> its GENERATE_ID key policy
    for table in model["tables"]:
        name = table.get("name") if isinstance(table, dict) else None
        if not isinstance(name, str) or not _IDENTIFIER.match(name) or name in table_defs:
            problems.add(errors.PLAN_MALFORMED, "target table name is missing, invalid or duplicated")
            continue
        columns: dict[str, ColumnDef] = {}
        for column in table.get("columns") or []:
            cname = column.get("name") if isinstance(column, dict) else None
            ctype = str(column.get("type", "")).upper() if isinstance(column, dict) else ""
            if not isinstance(cname, str) or not _IDENTIFIER.match(cname) or cname in columns:
                problems.add(errors.PLAN_MALFORMED, f"table '{name}' has an invalid or duplicated column name")
                continue
            if ctype not in registry.TARGET_TYPES:
                problems.add(errors.PLAN_MALFORMED,
                             f"column '{name}.{cname}' has unsupported type '{ctype}'")
                continue
            is_pk = column.get("key_role") == "PK"
            nullable = bool(column.get("nullable", True)) and not is_pk
            columns[cname] = ColumnDef(cname, ctype, nullable, is_pk,
                                       (not nullable) or bool(column.get("is_required", False)))
        if not columns:
            problems.add(errors.PLAN_MALFORMED, f"table '{name}' has no valid columns")
        table_defs[name] = columns
        pk = tuple(c.name for c in columns.values() if c.is_pk)
        table_pk[name] = pk
        policy = table.get("key_policy")
        if not pk:
            problems.add(errors.KEY_POLICY_UNDEFINED, f"table '{name}' declares no primary key column")
        elif not isinstance(policy, dict) or "strategy" not in policy:
            problems.add(errors.KEY_POLICY_UNDEFINED, f"table '{name}' declares no key_policy")
        else:
            if policy.get("strategy") not in KEY_STRATEGIES:
                problems.add(errors.KEY_POLICY_UNSUPPORTED,
                             f"table '{name}' key strategy '{policy.get('strategy')}' is not implemented "
                             f"(only {', '.join(KEY_STRATEGIES)})")
            elif policy.get("strategy") == KEY_STRATEGY_GENERATE_ID:
                generated_keys[name] = policy
                if len(pk) != 1:
                    problems.add(errors.KEY_POLICY_UNSUPPORTED,
                                 f"table '{name}' can generate a single-column primary key only")
            duplicate = policy.get("on_duplicate_in_batch")
            if duplicate is None:
                problems.add(errors.KEY_POLICY_UNDEFINED,
                             f"table '{name}' declares no on_duplicate_in_batch policy")
            elif duplicate != DUPLICATE_POLICY_QUARANTINE_ALL:
                problems.add(errors.KEY_POLICY_UNSUPPORTED,
                             f"table '{name}' duplicate policy '{duplicate}' is not implemented "
                             f"(only {DUPLICATE_POLICY_QUARANTINE_ALL})")

    # ---- source_to_target ----
    mappings: dict[str, dict[str, ColumnMapping]] = {name: {} for name in table_defs}
    rows = plan.get("source_to_target")
    if not isinstance(rows, list) or not rows:
        problems.add(errors.PLAN_MALFORMED, "mapping_plan.source_to_target must be a non-empty list")
        rows = []
    for row in rows:
        if not isinstance(row, dict):
            problems.add(errors.PLAN_MALFORMED, "source_to_target entries must be objects")
            continue
        table, column = row.get("target_table"), row.get("target_column")
        if table not in table_defs:
            problems.add(errors.TARGET_TABLE_NOT_FOUND, f"target table '{table}' is not in the Target model")
            continue
        definition = table_defs[table].get(column)
        if definition is None:
            problems.add(errors.TARGET_COLUMN_NOT_FOUND,
                         f"target column '{table}.{column}' is not in the Target model")
            continue
        if column in mappings[table]:
            problems.add(errors.TARGET_COLUMN_DUPLICATED, f"target column '{table}.{column}' is mapped twice")
            continue
        transform = row.get("transform")
        op = "identity" if transform is None else (transform or {}).get("op")
        args = {} if transform is None else (transform or {}).get("args") or {}
        issue = registry.transform_problem(op, args)
        if issue:
            problems.add(issue[0], f"{table}.{column}: {issue[1]}")
            continue
        output = registry.TRANSFORMS[op].output_type(args)
        if output != definition.type:
            problems.add(errors.TRANSFORM_TYPE_MISMATCH,
                         f"{table}.{column}: transform '{op}' yields {output} but the target is "
                         f"{definition.type}; declare an explicit conversion")
            continue
        source = row.get("source_column")
        policy = generated_keys.get(table)
        generated_target = policy is not None and table_pk[table] == (column,)
        if op == registry.GENERATE_KEY or generated_target:
            # Rule, key policy and primary key must agree; only then is a Source link not needed.
            if not (op == registry.GENERATE_KEY and generated_target and source is None
                    and args.get("prefix") == policy.get("prefix")
                    and args["key_id"].endswith(f"/{table}.{column}")):
                problems.add(errors.KEY_POLICY_UNSUPPORTED,
                             f"{table}.{column}: the key generation rule does not match the primary key "
                             "and its key policy")
                continue
            mappings[table][column] = ColumnMapping(column, config.RECORD_ID_COLUMN, config.RECORD_ID_COLUMN,
                                                    op, args, definition.type)
            continue
        if source not in bound:
            problems.add(errors.SOURCE_COLUMN_NOT_FOUND, f"{table}.{column}: source column is not bound")
            continue
        mappings[table][column] = ColumnMapping(column, source, bound[source], op, args, definition.type)

    if plan.get("unmapped_required_targets"):
        problems.add(errors.REQUIRED_TARGET_UNMAPPED,
                     "plan lists unmapped_required_targets; resolve them before release")
    for table, columns in table_defs.items():
        for column in columns.values():
            if column.is_required and column.name not in mappings[table]:
                problems.add(errors.REQUIRED_TARGET_UNMAPPED,
                             f"required target column '{table}.{column.name}' has no mapping")

    # ---- relationships ----
    edges: list[tuple[str, str]] = []
    foreign_keys: dict[str, list[ForeignKey]] = {name: [] for name in table_defs}
    declared = {}
    for item in plan.get("relationships") or []:
        key = (item.get("target_fk"), item.get("references")) if isinstance(item, dict) else None
        declared[key] = item
    for rel in model.get("relationships") or []:
        child = _ref(rel.get("from")) if isinstance(rel, dict) else None
        parent = _ref(rel.get("to")) if isinstance(rel, dict) else None
        if not child or not parent or child[0] not in table_defs or parent[0] not in table_defs \
                or child[1] not in table_defs[child[0]] or parent[1] not in table_defs[parent[0]]:
            label = f"{rel.get('from')!r} -> {rel.get('to')!r}" if isinstance(rel, dict) else "<invalid>"
            problems.add(errors.RELATIONSHIP_REFERENCE_INVALID,
                         f"relationship {label} references a table or column outside the Target model")
            continue
        label = f"{rel['from']} -> {rel['to']}"
        if child[0] == parent[0]:
            problems.add(errors.RELATIONSHIP_CYCLE, f"relationship {label} references its own table")
            continue
        if table_pk[parent[0]] != (parent[1],):
            problems.add(errors.RELATIONSHIP_REFERENCE_INVALID,
                         f"relationship {label} must reference the single-column primary key of the parent")
            continue
        if table_defs[child[0]][child[1]].type != table_defs[parent[0]][parent[1]].type:
            problems.add(errors.RELATIONSHIP_REFERENCE_INVALID, f"relationship {label} joins different types")
            continue
        policy = rel.get("on_missing_policy")
        if policy not in (None, registry.ON_FAIL_QUARANTINE):
            problems.add(errors.DISPOSITION_UNSUPPORTED if policy in registry.ON_FAIL_UNSUPPORTED
                         else errors.KEY_POLICY_UNSUPPORTED,
                         f"relationship {label}: on_missing_policy '{policy}' is not implemented")
            continue
        resolution = (declared.get((rel["from"], rel["to"])) or {}).get("resolution")
        if not isinstance(resolution, dict) or resolution.get("op") != RESOLUTION_OP:
            problems.add(errors.RELATIONSHIP_RESOLUTION_UNSUPPORTED,
                         f"relationship {label}: only resolution op '{RESOLUTION_OP}' is implemented")
            continue
        mapped = mappings[child[0]].get(child[1])
        if mapped is None or mapped.op == registry.GENERATE_KEY:
            problems.add(errors.RELATIONSHIP_RESOLUTION_UNSUPPORTED,
                         f"relationship {label}: the foreign key column is not mapped from a source column")
            continue
        source_key = resolution.get("source_key")
        if source_key is not None and str(source_key).casefold() != mapped.source_column.casefold():
            problems.add(errors.RELATIONSHIP_RESOLUTION_UNSUPPORTED,
                         f"relationship {label}: source_key differs from the column mapped to the foreign key")
            continue
        edges.append((parent[0], child[0]))
        foreign_keys[child[0]].append(
            ForeignKey(child[1], parent[0], parent[1], registry.ON_FAIL_QUARANTINE,
                       f"{child[0]}.{child[1]}.foreign_key_exists"))

    # ---- validations ----
    rules: dict[str, list[RuleSpec]] = {name: [] for name in table_defs}
    for item in plan.get("validations") or []:
        ref = _ref(item.get("target")) if isinstance(item, dict) else None
        if not ref or ref[0] not in table_defs or ref[1] not in table_defs[ref[0]]:
            problems.add(errors.TARGET_COLUMN_NOT_FOUND, "validation target is not a Target model column")
            continue
        table, column = ref
        ctype = table_defs[table][column].type
        rule, args = item.get("rule"), item.get("args") or {}
        issue = registry.validation_problem(rule, args, ctype)
        if issue:
            problems.add(issue[0], f"{table}.{column}: {issue[1]}")
            continue
        on_fail = item.get("on_fail", registry.ON_FAIL_QUARANTINE)
        if on_fail not in registry.ON_FAIL_SUPPORTED:
            problems.add(errors.DISPOSITION_UNSUPPORTED if on_fail in registry.ON_FAIL_UNSUPPORTED
                         else errors.PLAN_MALFORMED,
                         f"{table}.{column}: on_fail '{on_fail}' is not implemented")
            continue
        spec = registry.VALIDATIONS[rule]
        if spec.relational:
            if not any(fk.child_column == column for fk in foreign_keys[table]):
                problems.add(errors.RELATIONSHIP_REFERENCE_INVALID,
                             f"{table}.{column}: '{rule}' needs a declared relationship on this column")
            else:  # honour the declared disposition of the implicit relationship check
                foreign_keys[table] = [
                    ForeignKey(fk.child_column, fk.parent_table, fk.parent_column, on_fail, fk.rule_id)
                    if fk.child_column == column else fk for fk in foreign_keys[table]]
            continue
        rules[table].append(RuleSpec(f"{table}.{column}.{rule}", table, column, rule, dict(args),
                                     on_fail, spec.error_code))

    # ---- order ----
    order, in_cycle = topological_order(sorted(table_defs), edges)
    if in_cycle:
        problems.add(errors.RELATIONSHIP_CYCLE, "tables form a foreign key cycle: " + ", ".join(in_cycle))
    declared_order = plan.get("load_order")
    if declared_order is not None and not in_cycle:
        position = {name: index for index, name in enumerate(declared_order)} \
            if isinstance(declared_order, list) else {}
        valid = (isinstance(declared_order, list) and len(position) == len(declared_order)
                 and set(position) == set(table_defs)
                 and all(position[parent] < position[child] for parent, child in edges))
        if valid:
            order = list(declared_order)
        else:
            problems.add(errors.LOAD_ORDER_INVALID,
                         "load_order must list every target table once, parents before children")

    problems.raise_if_any()

    used_silver = sorted({m.silver_column for table in mappings.values() for m in table.values()
                          if m.op != registry.GENERATE_KEY})  # business columns only
    tables = {
        name: TablePlan(
            name=name,
            columns=tuple(table_defs[name].values()),
            pk=table_pk[name],
            mappings=tuple(mappings[name][c] for c in table_defs[name] if c in mappings[name]),
            rules=tuple(rules[name]),
            foreign_keys=tuple(foreign_keys[name]),
        )
        for name in table_defs
    }
    return ExecutionPlan(
        mapping_release_id=str(package["mapping_release_id"]),
        mapping_revision=str(package["mapping_revision"]),
        target_model_id=str(model["target_model_id"]),
        target_model_revision=str(model["revision"]),
        package_sha256="",
        load_order=tuple(order),
        tables=tables,
        silver_columns=tuple(used_silver),
    )


def target_plan(package: dict[str, Any]) -> ExecutionPlan:
    """The validated Target contract of a release without a Source: used by the Gold load, which
    reads candidate rows, so Source columns are bound to their own names."""
    rows = (package.get("mapping_plan") or {}).get("source_to_target")
    names = {row["source_column"] for row in rows or [] if isinstance(row, dict)
             and isinstance(row.get("source_column"), str)}
    return validate_plan(package, {name: name for name in names})


def prepare_plan(package: dict[str, Any], silver_columns: list[str], package_sha256: str) -> ExecutionPlan:
    """Steps 6-8 in order: bind, validate, order. Raises PlanError before any data is touched."""
    bound = bind_source_columns(package, silver_columns)
    plan = validate_plan(package, bound)
    return replace(plan, package_sha256=package_sha256)
