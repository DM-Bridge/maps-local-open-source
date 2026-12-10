"""Write the shared Canonical Staging Delta table."""

from typing import Any

from pyspark.sql import DataFrame

from common.config import CANONICAL_TABLE


def write_canonical(
    canonical_df: DataFrame,
    table_name: str = CANONICAL_TABLE,
) -> str:
    """Replace Canonical Staging data and schema for the current file.

    The pipeline must process files sequentially because this is one shared
    staging table. Cleanup after the complete file pipeline is a separate step.
    """
    if not table_name or not table_name.strip():
        raise ValueError("table_name is required")

    columns = canonical_df.columns
    expected_columns = [f"C{index}" for index in range(1, len(columns) + 1)]
    if not columns or columns != expected_columns:
        raise ValueError(
            "Canonical columns must be contiguous C1..Cn; "
            f"actual={columns}, expected={expected_columns}"
        )

    (
        canonical_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_name)
    )
    return table_name
