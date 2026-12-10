"""Real-Spark tests for the empty-sample fallback in type inference.

Requires Java and pyspark (see AGENTS.md). The Delta repository is stubbed
because these tests run with persist=False.
"""

import importlib
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))

BATCH, FILE, SCHEMA = "batch-1", "file-1", "schema-1"
LINEAGE = ("__maps_meta_batch_id", "__maps_meta_file_id")


def _stub_delta():
    delta = types.ModuleType("delta")
    tables = types.ModuleType("delta.tables")
    tables.DeltaTable = object
    delta.tables = tables
    return {"delta": delta, "delta.tables": tables}


class SampleFallbackTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("type-inference-fallback-test")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        with patch.dict(sys.modules, _stub_delta()):
            cls.runner = importlib.import_module("type_inference.inference_runner")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _bronze(self, rows):
        """rows: dicts of business values; lineage defaults to this file."""
        # Built with SQL literals so no Python worker is needed (the plan stays
        # entirely on the JVM, which keeps the test portable to Windows).
        def lit(value):
            if value is None:
                return "CAST(NULL AS STRING)"
            return "'" + value.replace("\\", "\\\\").replace("'", "\'") + "'"

        values = ", ".join(
            "(" + ", ".join(
                lit(v) for v in (r.get("batch", BATCH), r.get("file", FILE), r["a"], r["b"])
            ) + ")"
            for r in rows
        )
        return self.spark.sql(
            f"SELECT * FROM VALUES {values} AS t({', '.join([*LINEAGE, 'a', 'b'])})"
        )

    @staticmethod
    def _schema():
        return [
            {"column_position": 1, "column_name": "a", "source_data_type": "STRING"},
            {"column_position": 2, "column_name": "b", "source_data_type": "STRING"},
        ]

    def _run(self, bronze, fraction=0.1, seed=42):
        # Only createDataFrame (final result wrapper) is replaced; it would need a
        # Python worker. All inference/sampling still runs on the real Spark plan.
        spark = types.SimpleNamespace(createDataFrame=lambda records, schema=None: records)
        out = self.runner.infer_file_types(
            spark=spark, bronze_df=bronze, batch_id=BATCH, file_id=FILE,
            schema_id=SCHEMA, schema_info=self._schema(),
            sample_fraction=fraction, sample_seed=seed, persist=False,
        )
        return {r["column_name"]: r for r in out}

    def _seed_with_empty_sample(self, bronze, column, fraction):
        """Find a seed whose random sample has no usable value for `column`."""
        for seed in range(500):
            rows = (
                bronze.filter(bronze[LINEAGE[1]] == FILE)
                .sample(False, fraction, seed).collect()
            )
            if rows and all((r[column] or "").strip() == "" for r in rows):
                return seed
        self.fail("no seed produced an empty sample for the test data")

    def _sparse_rows(self, total=42, non_blank_at=7, value="123"):
        return [
            {"a": f"{i}", "b": value if i == non_blank_at else None}
            for i in range(total)
        ]

    def test_empty_sample_with_data_infers_from_one_fallback_value(self):
        bronze = self._bronze(self._sparse_rows())
        seed = self._seed_with_empty_sample(bronze, "b", 0.1)

        result = self._run(bronze, seed=seed)

        b = result["b"]
        self.assertEqual(b["inferred_data_type"], "INTEGER")
        self.assertEqual(b["inference_status"], "SUCCESS")
        self.assertEqual(b["inference_reason"], "ALL_INTEGER")
        self.assertEqual(b["sample_count"], 1)
        self.assertEqual(b["inference_method"], "RULE_BASED_FALLBACK_SAMPLE")
        self.assertAlmostEqual(b["sample_fraction"], 1 / 42)
        # The column that was sampled normally keeps the nominal fraction/method.
        self.assertEqual(result["a"]["inference_method"], "RULE_BASED_SAMPLE")
        self.assertAlmostEqual(result["a"]["sample_fraction"], 0.1)
        self.assertGreater(result["a"]["sample_count"], 0)

    def test_all_null_or_blank_column_stays_no_data(self):
        rows = [{"a": str(i), "b": (None, "", "   ", "\t")[i % 4]} for i in range(42)]
        result = self._run(self._bronze(rows))

        b = result["b"]
        self.assertEqual(b["inferred_data_type"], "UNKNOWN")
        self.assertEqual(b["inference_status"], "NO_DATA")
        self.assertEqual(b["inference_reason"], "NO_VALID_SAMPLE")
        self.assertEqual(b["sample_count"], 0)
        self.assertEqual(b["inference_method"], "RULE_BASED_SAMPLE")
        self.assertAlmostEqual(b["sample_fraction"], 0.1)

    def test_no_full_scan_when_random_sample_has_values(self):
        rows = [{"a": str(i), "b": str(i)} for i in range(42)]
        with patch.object(self.runner, "_select_fallback_values") as fallback:
            result = self._run(self._bronze(rows), fraction=1.0)

        fallback.assert_not_called()
        self.assertEqual(result["b"]["sample_count"], 42)
        self.assertEqual(result["b"]["inference_method"], "RULE_BASED_SAMPLE")

    def test_fallback_scans_only_columns_without_samples(self):
        bronze = self._bronze(self._sparse_rows())
        seed = self._seed_with_empty_sample(bronze, "b", 0.1)
        real = self.runner._select_fallback_values
        with patch.object(self.runner, "_select_fallback_values", side_effect=real) as spy:
            self._run(bronze, seed=seed)

        self.assertEqual(spy.call_args.args[1], ["b"])

    def test_fallback_ignores_other_columns_and_other_files(self):
        rows = self._sparse_rows(non_blank_at=7, value="2024-01-31")
        # Same column has values in another file and another batch; column "a"
        # holds integers. None of these may leak into file-1/batch-1 column "b".
        rows += [{"file": "file-2", "a": "x", "b": "not-a-date"} for _ in range(5)]
        rows += [{"batch": "batch-2", "a": "y", "b": "9999"} for _ in range(5)]
        bronze = self._bronze(rows)
        seed = self._seed_with_empty_sample(bronze, "b", 0.1)

        result = self._run(bronze, seed=seed)

        self.assertEqual(result["b"]["inferred_data_type"], "DATE")
        self.assertEqual(result["b"]["sample_count"], 1)
        self.assertAlmostEqual(result["b"]["sample_fraction"], 1 / 42)

    def test_other_file_values_do_not_hide_empty_column(self):
        rows = [{"a": str(i), "b": None} for i in range(42)]
        rows += [{"file": "file-2", "a": "x", "b": "123"} for _ in range(5)]

        result = self._run(self._bronze(rows))

        self.assertEqual(result["b"]["inference_status"], "NO_DATA")
        self.assertEqual(result["b"]["sample_count"], 0)

    def test_fallback_uses_same_cleaning_and_type_rules_as_sampling(self):
        for value, expected_type, expected_reason in (
            ("  456  ", "INTEGER", "ALL_INTEGER"),      # trimmed like sampled values
            ("007", "STRING", "LEADING_ZERO"),           # same leading-zero rule
            ("true", "BOOLEAN", "ALL_BOOLEAN"),
        ):
            with self.subTest(value=value):
                bronze = self._bronze(self._sparse_rows(value=value))
                seed = self._seed_with_empty_sample(bronze, "b", 0.1)
                b = self._run(bronze, seed=seed)["b"]
                self.assertEqual(b["inferred_data_type"], expected_type)
                self.assertEqual(b["inference_reason"], expected_reason)
                self.assertEqual(b["sample_count"], 1)

    def test_fallback_pick_is_reproducible(self):
        rows = [
            {"a": str(i), "b": ("11", "x1", "2024-01-01")[i % 3] if i % 7 == 0 else None}
            for i in range(42)
        ]
        bronze = self._bronze(rows)
        seed = self._seed_with_empty_sample(bronze, "b", 0.02)

        first = self._run(bronze, fraction=0.02, seed=seed)["b"]
        second = self._run(bronze, fraction=0.02, seed=seed)["b"]

        self.assertEqual(first, second)
        self.assertEqual(first["sample_count"], 1)


if __name__ == "__main__":
    unittest.main()
