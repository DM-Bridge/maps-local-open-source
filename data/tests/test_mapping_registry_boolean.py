"""parse_boolean: explicit true/false table, no Spark cast semantics."""
import os
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from data_pipeline.mapping_run import mapping_errors as errors
from data_pipeline.mapping_run import mapping_registry as registry


class ParseBooleanSpecTests(unittest.TestCase):
    def problem(self, args):
        return registry.transform_problem("parse_boolean", args)

    def test_valid_table_is_accepted_and_yields_boolean(self):
        args = {"mapping": {"Y": True, "N": False}}
        self.assertIsNone(self.problem(args))
        self.assertEqual(registry.TRANSFORMS["parse_boolean"].output_type(args), "BOOLEAN")
        self.assertEqual(registry.TRANSFORMS["parse_boolean"].error_code, errors.VALUE_MAP_UNMAPPED)

    def test_malformed_tables_are_rejected(self):
        for args in ({}, {"mapping": {}}, {"mapping": {"Y": "true"}}, {"mapping": {"Y": 1}},
                     {"mapping": {"": True}}, {"mapping": {" Y": True}}, {"mapping": ["Y"]},
                     {"mapping": {"Y": True}, "extra": 1}):
            with self.subTest(args=args):
                self.assertEqual(self.problem(args)[0], errors.TRANSFORM_ARGS_INVALID)

    def test_listed_in_registry(self):
        self.assertIn("parse_boolean", registry.describe_registry()["transforms"])


class ParseBooleanSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from pyspark.sql import SparkSession
        except ImportError as exc:  # pragma: no cover
            raise unittest.SkipTest("pyspark is not installed") from exc
        last = None
        # Local Windows sometimes fails the very first listen() ("Bad address: listen"); a retry is
        # enough and is not a property of the code under test.
        for _ in range(3):
            try:
                cls.spark = (
                    SparkSession.builder.master("local[2]")
                    .config("spark.ui.enabled", "false")
                    .config("spark.driver.bindAddress", "127.0.0.1")
                    .config("spark.driver.host", "127.0.0.1")
                    .appName("parse-boolean")
                    .getOrCreate()
                )
                return
            except Exception as exc:  # noqa: BLE001
                last = exc
        raise unittest.SkipTest(f"local Spark could not start: {type(last).__name__}") from last

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_exact_table_blank_and_unmapped_values(self):
        from pyspark.sql import functions as F

        frame = self.spark.createDataFrame(
            [(1, "Y"), (2, " N "), (3, "y"), (4, "true"), (5, ""), (6, None), (7, "X")], ["id", "v"])
        spec = registry.TRANSFORMS["parse_boolean"]
        out = frame.select("id", spec.build(F, F.col("v"), {"mapping": {"Y": True, "N": False}}).alias("b"))
        got = {row["id"]: row["b"] for row in out.collect()}
        # Case-sensitive and exact after trim: Spark's own cast would have accepted 'y'/'true'.
        self.assertEqual(got, {1: True, 2: False, 3: None, 4: None, 5: None, 6: None, 7: None})
        self.assertEqual(out.schema["b"].dataType.simpleString(), "boolean")


if __name__ == "__main__":
    unittest.main()
