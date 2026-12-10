import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

MODULE_DIR = Path(__file__).resolve().parents[1] / "fabric" / "Baseline" / "04_gold_validation_run.Notebook" / "Resources" / "builtin"
sys.path.insert(0, str(MODULE_DIR))
os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")

import gold_validation_runner as gv


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("gold-validation-pk-dedup-tests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def candidate(spark, rows):
    return spark.createDataFrame(
        rows,
        ["CNSL_ID", "_source_system", "_source_record_key", "_source_batch_id", "_source_table"],
    )


def remediate(spark, rows):
    result, fixed_count = gv._remediate_pk_dedup(candidate(spark, rows), "COUNSEL")
    return {
        (row["_source_system"], row["_source_batch_id"], row["_source_record_key"]):
        (row["CNSL_ID"], row["_remediated_CNSL_ID"])
        for row in result.collect()
    }, fixed_count


def test_no_duplicate_in_applicable_source_is_left_unchanged(spark):
    actual, fixed_count = remediate(spark, [
        ("C1", "legacy", "001", "b1", "LEGACY_COUNSEL"),
        ("C1", "outbound", "002", "b1", "OUT_COUNSEL"),
    ])

    assert fixed_count == 0
    assert actual[("outbound", "b1", "002")] == ("C1", None)
    assert actual[("legacy", "b1", "001")] == ("C1", None)


def test_duplicate_in_applicable_source_gets_one_deterministic_suffix(spark):
    actual, fixed_count = remediate(spark, [
        ("C1", "outbound", "002", "b1", "OUT_COUNSEL"),
        ("C1", "outbound", "001", "b1", "OUT_COUNSEL"),
    ])

    assert fixed_count == 1
    assert actual[("outbound", "b1", "001")] == ("C1", None)
    assert actual[("outbound", "b1", "002")] == ("C1-DUP2", "C1")


def test_generated_suffix_skips_an_existing_primary_key(spark):
    actual, fixed_count = remediate(spark, [
        ("C1", "outbound", "001", "b1", "OUT_COUNSEL"),
        ("C1", "outbound", "002", "b1", "OUT_COUNSEL"),
        ("C1-DUP2", "outbound", "003", "b1", "OUT_COUNSEL"),
    ])

    assert fixed_count == 1
    assert actual[("outbound", "b1", "001")][0] == "C1"
    assert actual[("outbound", "b1", "002")] == ("C1-DUP3", "C1")
    assert actual[("outbound", "b1", "003")][0] == "C1-DUP2"
    assert len({value[0] for value in actual.values()}) == len(actual)


def test_non_applicable_source_duplicates_are_not_remediated(spark):
    actual, fixed_count = remediate(spark, [
        ("C1", "legacy", "001", "b1", "LEGACY_COUNSEL"),
        ("C1", "legacy", "002", "b1", "LEGACY_COUNSEL"),
    ])

    assert fixed_count == 0
    assert {value[0] for value in actual.values()} == {"C1"}
    assert all(value[1] is None for value in actual.values())


def test_tied_record_keys_use_batch_as_stable_tiebreaker(spark):
    actual, fixed_count = remediate(spark, [
        ("C1", "outbound", "same-key", "b2", "OUT_COUNSEL"),
        ("C1", "outbound", "same-key", "b1", "OUT_COUNSEL"),
    ])

    assert fixed_count == 1
    assert actual[("outbound", "b1", "same-key")] == ("C1", None)
    assert actual[("outbound", "b2", "same-key")] == ("C1-DUP2", "C1")
