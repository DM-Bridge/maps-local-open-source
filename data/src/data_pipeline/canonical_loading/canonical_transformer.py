"""Transform one Bronze file to the shared C1..Cn Canonical shape."""

from collections.abc import Sequence
from typing import Any

from common.config import SYSTEM_COLUMN_PREFIX


def build_canonical_projection(
    bronze_columns: Sequence[str],
    schema_definition: Sequence[dict[str, Any]],
    system_column_prefix: str = SYSTEM_COLUMN_PREFIX,
) -> list[tuple[str, str]]:
    """Validate and return (source_name, canonical_name) pairs."""
    business_columns = [
        name for name in bronze_columns
        if not name.startswith(system_column_prefix)
    ]
    ordered_schema = sorted(
        schema_definition,
        key=lambda item: item["column_position"],
    )

    if not ordered_schema:
        raise ValueError("schema_definition is empty")

    expected_positions = list(range(1, len(ordered_schema) + 1))
    actual_positions = [item.get("column_position") for item in ordered_schema]
    if actual_positions != expected_positions:
        raise ValueError(
            f"Schema positions must be contiguous from 1: {actual_positions}"
        )

    expected_names = [item.get("column_name") for item in ordered_schema]
    if any(not isinstance(name, str) or not name for name in expected_names):
        raise ValueError("Schema Definition contains an empty column name")
    if len({name.casefold() for name in expected_names}) != len(expected_names):
        raise ValueError("Schema Definition contains duplicate column names")
    if len({name.casefold() for name in business_columns}) != len(business_columns):
        raise ValueError("Bronze DataFrame contains duplicate business columns")

    bronze_by_casefold = {name.casefold(): name for name in business_columns}
    expected_by_casefold = {name.casefold(): name for name in expected_names}

    missing = [
        name for name in expected_names
        if name.casefold() not in bronze_by_casefold
    ]
    unexpected = [
        name for name in business_columns
        if name.casefold() not in expected_by_casefold
    ]
    if missing or unexpected:
        raise ValueError(
            "Bronze columns do not match Schema Definition. "
            f"missing={missing}, unexpected={unexpected}"
        )

    return [
        (bronze_by_casefold[name.casefold()], f"C{index}")
        for index, name in enumerate(expected_names, start=1)
    ]


def transform_to_canonical(
    bronze_df: Any,
    schema_definition: Sequence[dict[str, Any]],
) -> Any:
    """Project business columns in schema order to C1, C2, ... names."""
    from pyspark.sql import functions as F

    projection = build_canonical_projection(
        bronze_columns=bronze_df.columns,
        schema_definition=schema_definition,
    )
    expressions = [
        F.col(f"`{source_name.replace('`', '``')}`").alias(target_name)
        for source_name, target_name in projection
    ]
    return bronze_df.select(*expressions)
