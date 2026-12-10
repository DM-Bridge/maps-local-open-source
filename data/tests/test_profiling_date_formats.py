"""DATE profiling parses every format type inference accepts (needs local Spark)."""

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(
    0,
    str(ROOT / "fabric" / "Data_Pipeline_Validation" / "004_profiling_run.Notebook"
        / "Resources" / "builtin"),
)

try:
    from pyspark.sql import SparkSession
except ImportError:  # pragma: no cover
    SparkSession = None

from profiling.profiling_functions import profile_column  # noqa: E402


@unittest.skipIf(SparkSession is None, "pyspark is not installed")
class ProfileDateFormatsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _profile(self, values):
        rows = ",".join(f"('{v}')" for v in values)
        df = self.spark.sql(f"select * from values {rows} as t(B)")
        return profile_column(df, "B", "DATE", "b", "f", "s", 1, None)

    def test_all_inferred_date_formats_are_parsed(self):
        record = self._profile(["19880314", "1990-01-02", "2000/12/31", "1975.09.26"])
        self.assertEqual(record["min_value"], "1975-09-26")
        self.assertEqual(record["max_value"], "2000-12-31")

    def test_invalid_dates_are_counted_instead_of_failing_the_profile(self):
        record = self._profile(["19880314", "19991340", "1999-99-99", "2023-02-30"])
        self.assertEqual(record["invalid_typed_value_count"], 3)
        self.assertEqual(record["total_count"], 4)
        self.assertEqual(record["min_value"], "1988-03-14")
        self.assertEqual(record["max_value"], "1988-03-14")

    def test_invalid_values_of_other_types_are_counted_with_ansi_on_or_off(self):
        for ansi in ("true", "false"):
            with self.subTest(ansi=ansi):
                self.spark.conf.set("spark.sql.ansi.enabled", ansi)
                df = self.spark.sql("select * from values ('1'), ('x'), ('7') as t(B)")
                for kind in ("INTEGER", "DECIMAL"):
                    record = profile_column(df, "B", kind, "b", "f", "s", 1, None)
                    self.assertEqual(record["invalid_typed_value_count"], 1)


if __name__ == "__main__":
    unittest.main()
