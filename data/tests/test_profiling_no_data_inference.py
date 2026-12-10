"""Spark-free tests: Profiling continues for Type Inference NO_DATA columns."""

import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(
    0,
    str(ROOT / "fabric" / "Data_Pipeline_Validation" / "004_profiling_run.Notebook"
        / "Resources" / "builtin"),
)

from profiling import profiling_functions, profiling_runner  # noqa: E402
from profiling.profiling_runner import (  # noqa: E402
    ProfilingExecutionError,
    validate_type_inference,
)

SCHEMA_ID = "5adccbb1-389b-4bac-a899-4bd2a4716b05"
SCHEMA = [
    {"column_position": 1, "column_name": "A"},
    {"column_position": 2, "column_name": "RJT_RSN_CD"},
    {"column_position": 3, "column_name": "C"},
]


def _row(position, name, inferred, status):
    return {"schema_id": SCHEMA_ID, "column_position": position, "column_name": name,
            "inferred_data_type": inferred, "inference_status": status}


def _rows(middle=("UNKNOWN", "NO_DATA")):
    return [_row(1, "A", "INTEGER", "SUCCESS"),
            _row(2, "RJT_RSN_CD", *middle),
            _row(3, "C", "STRING", "SUCCESS")]


class ValidateTypeInferenceTest(unittest.TestCase):
    def test_no_data_passes_and_metadata_is_preserved(self):
        result = validate_type_inference(SCHEMA_ID, SCHEMA, _rows())
        self.assertEqual(sorted(result), [1, 2, 3])
        self.assertEqual(result[2], {"column_name": "RJT_RSN_CD",
                                     "inferred_data_type": "UNKNOWN",
                                     "inference_status": "NO_DATA"})
        self.assertEqual(result[3]["inferred_data_type"], "STRING")

    def test_no_data_must_stay_unknown(self):
        with self.assertRaises(ProfilingExecutionError):
            validate_type_inference(SCHEMA_ID, SCHEMA, _rows(("STRING", "NO_DATA")))

    def test_unknown_status_passes_but_must_have_unknown_type(self):
        result = validate_type_inference(SCHEMA_ID, SCHEMA, _rows(("UNKNOWN", "UNKNOWN")))
        self.assertEqual(result[2]["inference_status"], "UNKNOWN")
        with self.assertRaises(ProfilingExecutionError):
            validate_type_inference(SCHEMA_ID, SCHEMA, _rows(("STRING", "UNKNOWN")))

    def test_real_failure_statuses_still_fail(self):
        for status in ("FAILED", "ERROR", "", None):
            with self.subTest(status=status), self.assertRaises(ProfilingExecutionError):
                validate_type_inference(SCHEMA_ID, SCHEMA, _rows(("STRING", status)))

    def test_other_validation_still_applies_with_no_data(self):
        with self.assertRaises(ProfilingExecutionError):  # missing column
            validate_type_inference(SCHEMA_ID, SCHEMA, _rows()[:2])
        with self.assertRaises(ProfilingExecutionError):  # name mismatch
            rows = _rows()
            rows[1]["column_name"] = "OTHER"
            validate_type_inference(SCHEMA_ID, SCHEMA, rows)
        with self.assertRaises(ProfilingExecutionError):  # schema mismatch
            rows = _rows()
            rows[1]["schema_id"] = "other"
            validate_type_inference(SCHEMA_ID, SCHEMA, rows)


_COLUMNS = ["A", "RJT_RSN_CD", "C", "__maps_meta_batch_id", "__maps_meta_file_id"]


def _field(name):
    return types.SimpleNamespace(
        name=name, dataType=types.SimpleNamespace(simpleString=lambda: "string"))


class _Frame:
    columns = _COLUMNS
    schema = types.SimpleNamespace(fields=[_field(c) for c in _COLUMNS])

    def filter(self, _):
        return self

    def limit(self, _):
        return self

    def count(self):
        return 1


class RunProfilingNoDataTest(unittest.TestCase):
    def test_columns_after_no_data_are_still_profiled(self):
        functions = types.SimpleNamespace(col=lambda name: _Col())
        pyspark = types.ModuleType("pyspark")
        sql = types.ModuleType("pyspark.sql")
        sql.functions = functions
        pyspark.sql = sql
        seen = []

        def fake_aggregates(column_name, inferred_data_type):
            seen.append((column_name, inferred_data_type))
            return {}, None

        def fake_profile(_stats, **kwargs):
            return {"column_name": kwargs["column_name"],
                    "inferred_data_type": kwargs["inferred_data_type"],
                    "distinct_ratio": None, "min_value": None, "max_value": None}

        inference = validate_type_inference(SCHEMA_ID, SCHEMA, _rows())
        with patch.dict(sys.modules, {"pyspark": pyspark, "pyspark.sql": sql,
                                      "pyspark.sql.functions": functions}), \
                patch.object(profiling_runner, "_metadata_for_file",
                             return_value=(SCHEMA_ID, SCHEMA, inference)), \
                patch.multiple(
                    profiling_runner,
                    column_aggregates=fake_aggregates,
                    collect_statistics=lambda _frame, groups: [dict(g) for g in groups],
                    count_distinct_values=lambda _frame, values: [0] * len(values),
                    assemble_profile=fake_profile):
            records = profiling_runner.run_profiling(
                spark=None, bronze_df=_Frame(), batch_id="b", file_id="f", persist=False)
        self.assertEqual(seen, [("A", "INTEGER"), ("RJT_RSN_CD", "UNKNOWN"), ("C", "STRING")])
        self.assertEqual(len(records), 3)


class _Col:
    def __eq__(self, other):
        return self

    def __and__(self, other):
        return self


class NoDataProfileRecordTest(unittest.TestCase):
    def test_empty_stats_become_null_record(self):
        stats = {"total_count": 5, "null_count": 5, "empty_count": 0, "distinct_count": 0,
                 "min_length": None, "max_length": None, "avg_length": None,
                 "min_value": None, "max_value": None}
        record = profiling_functions._build_profile_record(
            stats, "RJT_RSN_CD", "UNKNOWN", "b", "f", SCHEMA_ID, 2, None)
        self.assertEqual(record["inferred_data_type"], "UNKNOWN")
        self.assertEqual(record["total_count"], 5)
        self.assertEqual(record["null_count"], 5)
        for key in ("distinct_ratio", "min_length", "max_length", "avg_length",
                    "min_value", "max_value"):
            self.assertIsNone(record[key])


if __name__ == "__main__":
    unittest.main()
