"""Allow-listed transform and validation operations.

Plans are declarative JSON; this registry is the only code that can run. An operation id that is
not registered is rejected before execution. Nothing here evaluates strings from a plan as code:
plan arguments are checked against a typed parameter schema and then passed to Spark column
functions as literals.

Spec checking is pure Python. Spark expressions are built lazily so the registry can be
inspected without a Spark session.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Callable, Optional

from . import mapping_errors as errors

TARGET_TYPES = ("STRING", "INT", "LONG", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP")
NUMERIC_TYPES = ("INT", "LONG", "DOUBLE")
CAST_TARGETS = ("STRING", "INT", "LONG", "DOUBLE", "BOOLEAN")
_SPARK_TYPE = {"STRING": "string", "INT": "int", "LONG": "bigint", "DOUBLE": "double",
               "BOOLEAN": "boolean"}

ON_FAIL_QUARANTINE = "QUARANTINE_ROW"
ON_FAIL_WARN = "WARN"
ON_FAIL_UNSUPPORTED = ("REJECT_ROW",)  # named in the design; not implemented
ON_FAIL_SUPPORTED = (ON_FAIL_QUARANTINE, ON_FAIL_WARN)

# Operations named in discussions/design or the Baseline engine that this registry does NOT
# implement. They are rejected with UNSUPPORTED_TRANSFORM and a distinct detail.
KNOWN_UNIMPLEMENTED_TRANSFORMS = frozenset({
    "concat", "split", "substring", "regex_replace", "normalize_phone", "mask", "hash",
    "constant", "code_lookup", "lookup_existing_key", "resolve_target_key_lookup",
    "merge_duplicates", "format_date", "format_timestamp", "copy", "fk_lookup",
})
KNOWN_UNIMPLEMENTED_VALIDATIONS = frozenset({
    "regex_match", "unique", "reference_exists", "cross_field", "custom",
})

_DATETIME_FORMAT = re.compile(r"^[yMdHhmsSaZXxz'\-/:.\s]{1,40}$")

# Deterministic key derived from the Silver record id:
#   prefix + upper(sha256("maps-key-1|<key_id>|<record_id>"))[:KEY_LENGTH - len(prefix)]
# ``key_id`` is the fixed identifier of the target key. Run id, idempotency key, release id and
# Silver snapshot id are NOT hashed. Changing the algorithm, the hashed text or the length changes
# every key, so any such change needs a new KEY_ALGORITHM value.
GENERATE_KEY = "generate_key"
KEY_ALGORITHM = "maps-key-1"
KEY_LENGTH = 20
_KEY_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}/[A-Za-z_][A-Za-z0-9_]{0,127}\.[A-Za-z_][A-Za-z0-9_]{0,127}")
_KEY_PREFIX = re.compile(r"[A-Za-z0-9_-]{1,4}")  # at least 16 hex characters (64 bits) remain


@dataclass(frozen=True)
class ParamSpec:
    kind: str  # "str" | "int" | "number" | "str_list" | "str_map" | ("enum", values)
    required: bool = True
    enum: tuple[str, ...] = ()


@dataclass(frozen=True)
class TransformSpec:
    op: str
    description: str
    params: dict[str, ParamSpec]
    output_type: Callable[[dict[str, Any]], str]
    error_code: Optional[str]  # row error when a non-blank input yields NULL; None = cannot fail
    build: Callable[[Any, Any, dict[str, Any]], Any]  # (F, string_column, args) -> Column


@dataclass(frozen=True)
class ValidationSpec:
    rule: str
    description: str
    params: dict[str, ParamSpec]
    error_code: str
    column_types: tuple[str, ...]  # target types the rule may be applied to
    relational: bool = False  # evaluated by the engine, not by a column expression
    build: Optional[Callable[[Any, Any, dict[str, Any]], Any]] = None  # (F, value_col, args) -> violation


def _check_param(name: str, spec: ParamSpec, value: Any) -> Optional[str]:
    kind = spec.kind
    if kind == "str":
        ok = isinstance(value, str) and value != ""
    elif kind == "enum":
        ok = isinstance(value, str) and value in spec.enum
    elif kind == "int":
        ok = isinstance(value, int) and not isinstance(value, bool) and value >= 0
    elif kind == "number":
        ok = isinstance(value, (int, float)) and not isinstance(value, bool)
    elif kind == "str_list":
        ok = isinstance(value, list) and bool(value) and all(isinstance(v, str) for v in value)
    elif kind == "str_map":
        ok = (isinstance(value, dict) and bool(value)
              and all(isinstance(k, str) and isinstance(v, str) for k, v in value.items()))
    elif kind == "bool_map":
        # Keys are compared with the TRIMMED source value, so a key that is blank or has
        # surrounding whitespace could never match; reject it instead of silently never matching.
        ok = (isinstance(value, dict) and bool(value)
              and all(isinstance(k, str) and k != "" and k == k.strip() and isinstance(v, bool)
                      for k, v in value.items()))
    else:  # pragma: no cover - registry definition error
        ok = False
    return None if ok else f"argument '{name}' has an invalid value"


def check_args(params: dict[str, ParamSpec], args: Any) -> list[str]:
    """Return value-free problems for an args object; empty means valid."""
    if args is None:
        args = {}
    if not isinstance(args, dict):
        return ["args must be an object"]
    problems = [f"unknown argument '{name}'" for name in sorted(set(args) - set(params))]
    for name, spec in params.items():
        if name not in args or args[name] is None:
            if spec.required:
                problems.append(f"missing argument '{name}'")
            continue
        message = _check_param(name, spec, args[name])
        if message:
            problems.append(message)
    return problems


# --------------------------------------------------------------------------------------
# Spark builders (imported lazily)
# --------------------------------------------------------------------------------------

def _functions():
    from pyspark.sql import functions as F  # noqa: PLC0415

    return F


def _blank_to_null(F: Any, column: Any) -> Any:
    return F.when(F.trim(column) == F.lit(""), F.lit(None)).otherwise(column)


def _build_identity(F: Any, column: Any, args: dict[str, Any]) -> Any:
    return column


def _build_trim(F: Any, column: Any, args: dict[str, Any]) -> Any:
    return F.trim(column)


def _build_upper(F: Any, column: Any, args: dict[str, Any]) -> Any:
    return F.upper(F.trim(column))


def _build_lower(F: Any, column: Any, args: dict[str, Any]) -> Any:
    return F.lower(F.trim(column))


def _build_cast(F: Any, column: Any, args: dict[str, Any]) -> Any:
    target = args["to"]
    if target == "STRING":
        return column
    return _blank_to_null(F, column).cast(_SPARK_TYPE[target])


def _build_parse_date(F: Any, column: Any, args: dict[str, Any]) -> Any:
    return F.to_date(_blank_to_null(F, F.trim(column)), args["format"])


def _build_parse_timestamp(F: Any, column: Any, args: dict[str, Any]) -> Any:
    return F.to_timestamp(_blank_to_null(F, F.trim(column)), args["format"])


def _build_value_map(F: Any, column: Any, args: dict[str, Any]) -> Any:
    from itertools import chain  # noqa: PLC0415

    mapping = F.create_map(*chain.from_iterable((F.lit(k), F.lit(v)) for k, v in args["mapping"].items()))
    return mapping.getItem(F.trim(column))


def _build_parse_boolean(F: Any, column: Any, args: dict[str, Any]) -> Any:
    from itertools import chain  # noqa: PLC0415

    mapping = F.create_map(*chain.from_iterable((F.lit(k), F.lit(v)) for k, v in args["mapping"].items()))
    return mapping.getItem(F.trim(column))


def _build_generate_key(F: Any, column: Any, args: dict[str, Any]) -> Any:
    prefix = args.get("prefix") or ""
    # concat (not concat_ws): a missing record id must give NULL, never a key shared by such rows.
    digest = F.sha2(F.concat(F.lit(f"{KEY_ALGORITHM}|{args['key_id']}|"), column), 256)
    return F.concat(F.lit(prefix), F.upper(F.substring(digest, 1, KEY_LENGTH - len(prefix))))


TRANSFORMS: dict[str, TransformSpec] = {
    spec.op: spec for spec in (
        TransformSpec("identity", "pass the source string through unchanged", {},
                      lambda a: "STRING", None, _build_identity),
        TransformSpec("string_trim", "trim surrounding whitespace", {},
                      lambda a: "STRING", None, _build_trim),
        TransformSpec("string_upper", "trim then upper-case", {},
                      lambda a: "STRING", None, _build_upper),
        TransformSpec("string_lower", "trim then lower-case", {},
                      lambda a: "STRING", None, _build_lower),
        TransformSpec("cast", "convert the string to a primitive type; blank becomes NULL",
                      {"to": ParamSpec("enum", enum=CAST_TARGETS)},
                      lambda a: a["to"], errors.TYPE_CONVERSION_FAILED, _build_cast),
        TransformSpec("parse_date", "parse a date with a Java datetime pattern; blank becomes NULL",
                      {"format": ParamSpec("str")},
                      lambda a: "DATE", errors.DATE_PARSE_FAILED, _build_parse_date),
        TransformSpec("parse_timestamp", "parse a timestamp with a Java datetime pattern; blank becomes NULL",
                      {"format": ParamSpec("str")},
                      lambda a: "TIMESTAMP", errors.TIMESTAMP_PARSE_FAILED, _build_parse_timestamp),
        TransformSpec(GENERATE_KEY, "deterministic primary key from the Silver record id; takes no source column",
                      {"key_id": ParamSpec("str"), "prefix": ParamSpec("str", required=False)},
                      lambda a: "STRING", None, _build_generate_key),
        TransformSpec("value_map", "map exact (trimmed) source strings to declared strings; no default",
                      {"mapping": ParamSpec("str_map")},
                      lambda a: "STRING", errors.VALUE_MAP_UNMAPPED, _build_value_map),
        TransformSpec("parse_boolean",
                      "map exact (trimmed, case-sensitive) source strings to declared true/false; "
                      "blank becomes NULL; no default and no Spark cast semantics",
                      {"mapping": ParamSpec("bool_map")},
                      lambda a: "BOOLEAN", errors.VALUE_MAP_UNMAPPED, _build_parse_boolean),
    )
}


def _violation_not_null(F: Any, value: Any, args: dict[str, Any]) -> Any:
    return value.isNull()


def _violation_allowed_values(F: Any, value: Any, args: dict[str, Any]) -> Any:
    return value.isNotNull() & (~value.cast("string").isin(*args["values"]))


def _violation_max_length(F: Any, value: Any, args: dict[str, Any]) -> Any:
    return value.isNotNull() & (F.length(value.cast("string")) > F.lit(args["max"]))


def _violation_range(F: Any, value: Any, args: dict[str, Any]) -> Any:
    condition = F.lit(False)
    if args.get("min") is not None:
        condition = condition | (value < F.lit(args["min"]))
    if args.get("max") is not None:
        condition = condition | (value > F.lit(args["max"]))
    return value.isNotNull() & condition


VALIDATIONS: dict[str, ValidationSpec] = {
    spec.rule: spec for spec in (
        ValidationSpec("not_null", "value must be present", {}, errors.REQUIRED_VALUE_MISSING,
                       TARGET_TYPES, build=_violation_not_null),
        ValidationSpec("allowed_values", "value must be one of the declared strings",
                       {"values": ParamSpec("str_list")}, errors.VALUE_NOT_ALLOWED,
                       ("STRING",), build=_violation_allowed_values),
        ValidationSpec("max_length", "string length must not exceed max",
                       {"max": ParamSpec("int")}, errors.VALUE_TOO_LONG,
                       ("STRING",), build=_violation_max_length),
        ValidationSpec("range", "numeric value must be within min/max (inclusive)",
                       {"min": ParamSpec("number", required=False), "max": ParamSpec("number", required=False)},
                       errors.VALUE_OUT_OF_RANGE, NUMERIC_TYPES, build=_violation_range),
        ValidationSpec("foreign_key_exists", "the parent key must exist in the parent Gold table",
                       {}, errors.FK_UNRESOLVED, TARGET_TYPES, relational=True),
    )
}


def check_datetime_format(fmt: Any) -> Optional[str]:
    if not isinstance(fmt, str) or not _DATETIME_FORMAT.match(fmt):
        return "argument 'format' is not an allowed datetime pattern"
    return None


def transform_problem(op: Any, args: Any) -> Optional[tuple[str, str]]:
    """Return ``(error_code, detail)`` if the transform is unsupported or its args are invalid."""
    if not isinstance(op, str) or not op:
        return errors.PLAN_MALFORMED, "transform.op must be a non-empty string"
    spec = TRANSFORMS.get(op)
    if spec is None:
        kind = "known but not implemented" if op in KNOWN_UNIMPLEMENTED_TRANSFORMS else "unknown"
        return errors.UNSUPPORTED_TRANSFORM, f"transform '{op}' is {kind} in registry {registry_version()}"
    problems = check_args(spec.params, args)
    if not problems and op in ("parse_date", "parse_timestamp"):
        message = check_datetime_format((args or {}).get("format"))
        if message:
            problems.append(message)
    if not problems and op == GENERATE_KEY:
        if not _KEY_ID.fullmatch(args["key_id"]):
            problems.append("argument 'key_id' is not a target key identifier")
        if args.get("prefix") is not None and not _KEY_PREFIX.fullmatch(args["prefix"]):
            problems.append("argument 'prefix' must be 1 to 4 letters, digits, '_' or '-'")
    if problems:
        return errors.TRANSFORM_ARGS_INVALID, f"transform '{op}': " + "; ".join(problems)
    return None


def validation_problem(rule: Any, args: Any, column_type: str) -> Optional[tuple[str, str]]:
    if not isinstance(rule, str) or not rule:
        return errors.PLAN_MALFORMED, "validation.rule must be a non-empty string"
    spec = VALIDATIONS.get(rule)
    if spec is None:
        kind = "known but not implemented" if rule in KNOWN_UNIMPLEMENTED_VALIDATIONS else "unknown"
        return errors.UNSUPPORTED_VALIDATION, f"validation '{rule}' is {kind} in registry {registry_version()}"
    if column_type not in spec.column_types:
        return errors.TRANSFORM_TYPE_MISMATCH, f"validation '{rule}' does not apply to type {column_type}"
    problems = check_args(spec.params, args)
    if problems:
        return errors.TRANSFORM_ARGS_INVALID, f"validation '{rule}': " + "; ".join(problems)
    return None


def registry_version() -> str:
    from .mapping_config import TRANSFORM_REGISTRY_VERSION  # noqa: PLC0415

    return TRANSFORM_REGISTRY_VERSION


def describe_registry() -> dict[str, Any]:
    """Machine-readable listing of what this registry version supports (for docs and run details)."""
    return {
        "registry_version": registry_version(),
        "transforms": sorted(TRANSFORMS),
        "validations": sorted(VALIDATIONS),
        "known_unimplemented_transforms": sorted(KNOWN_UNIMPLEMENTED_TRANSFORMS),
        "known_unimplemented_validations": sorted(KNOWN_UNIMPLEMENTED_VALIDATIONS),
    }


def spark_type_name(target_type: str) -> str:
    """Spark SQL type name for a target type (DATE/TIMESTAMP are named the same)."""
    return _SPARK_TYPE.get(target_type, target_type.lower())
