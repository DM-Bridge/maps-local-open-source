"""Batched Profiling aggregation: same metrics for any batch size (needs local Spark).

Input comes from SQL literals, so no Python worker is needed. The Delta write is
replaced by a recorder; the join and validation before it run for real.
"""

import math
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(
    0, str(ROOT / "fabric/Development_bolyun/004_profiling_blk.Notebook/Resources/builtin")
)

from profiling import profiling_repository, profiling_runner  # noqa: E402
from profiling.profiling_functions import profile_column  # noqa: E402

try:
    from pyspark.sql import SparkSession
except ImportError:  # pragma: no cover
    SparkSession = None

BATCH = "batch-1"
FILE = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
# (column name, inferred type, semantic type)
COLUMNS = [
    ("id.no", "INTEGER", None),
    ("a`b", "STRING", None),
    ("amount", "DECIMAL", None),
    ("day", "DATE", None),
    ("nothing", "UNKNOWN", None),
    ("e mail", "STRING", "EMAIL"),
]
ROWS = [
    r"('5', 'a', '1.5', '20240101', NULL, 'a@example.com')",
    r"(' ', 'a ', '10', '2023/12/31', '', ' a@example.com ')",
    r"(NULL, ' a', '10.00', '2023-02-30', '  ', 'bad')",
    r"('x', '', '2.25', '', NULL, '\t')",
    r"('-3', NULL, 'abc', NULL, NULL, NULL)",
    r"('', '\t', NULL, '2024-01-01', '', '')",
]
# Rows of another batch and another file must not change any metric.
OTHER_ROW = r"('999999', 'zzzzzzzz', '999', '2999-01-01', 'value', 'z@example.com')"
EXPECTED_FIELDS = (
    "null_count", "empty_count", "distinct_count", "distinct_ratio", "min_length",
    "max_length", "avg_length", "min_value", "max_value", "type_invalid_count",
)
EXPECTED = {
    "id.no": (1, 2, 3, 1.0, None, None, None, "-3", "5", 1),
    "a`b": (1, 1, 4, 1.0, 1, 2, 1.5, None, None, 0),
    "day": (1, 1, 4, 1.0, None, None, None, "2023-12-31", "2024-01-01", 1),
    "nothing": (3, 3, 0, None, None, None, None, None, None, 0),
}


def _quoted(name):
    return "`" + name.replace("`", "``") + "`"


@unittest.skipIf(SparkSession is None, "pyspark is not installed")
class BatchAggregationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[1]").getOrCreate()
        names = [_quoted(name) for name, _, _ in COLUMNS]
        scopes = [(row, BATCH, FILE) for row in ROWS] + [
            (OTHER_ROW, "batch-0", FILE), (OTHER_ROW, BATCH, "other-file")]
        values = ", ".join(f"{row[:-1]}, '{batch}', '{file}')" for row, batch, file in scopes)
        lineage = [profiling_runner.BRONZE_BATCH_ID_COLUMN,
                   profiling_runner.BRONZE_FILE_ID_COLUMN]
        cls.bronze = cls.spark.sql(
            f"SELECT * FROM VALUES {values} AS t({', '.join(names + lineage)})")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def metadata(self):
        definition = [{"column_position": i, "column_name": name}
                      for i, (name, _, _) in enumerate(COLUMNS, start=1)]
        inference = {
            i: {"column_name": name, "inferred_data_type": kind, "semantic_type": semantic,
                "semantic_status": "CONFIRMED" if semantic else None}
            for i, (name, kind, semantic) in enumerate(COLUMNS, start=1)
        }
        return "schema-1", definition, inference

    def run_profiling(self, statistics_size, distinct_size):
        saved, queries = [], []

        def counting(function):
            def wrapper(frame, inputs):
                queries.append(len(inputs))
                return function(frame, inputs)

            return mock.patch.object(profiling_runner, function.__name__, side_effect=wrapper)

        def save(_spark, profiles, conformance, _table, display=None):
            saved.extend(profiling_repository.combine_profile_records(
                profiles, conformance, display))

        with mock.patch.object(profiling_runner, "_metadata_for_file",
                               return_value=self.metadata()), \
                mock.patch.object(profiling_runner, "STATISTICS_COLUMNS_PER_QUERY",
                                  statistics_size), \
                mock.patch.object(profiling_runner, "DISTINCT_COLUMNS_PER_QUERY",
                                  distinct_size), \
                counting(profiling_runner.collect_statistics), \
                counting(profiling_runner.count_distinct_values), \
                mock.patch.object(profiling_runner, "save_profile_results", side_effect=save):
            records = profiling_runner.run_profiling(self.spark, self.bronze, BATCH, FILE)
        for row in saved:
            del row["profiled_at"]
        return records, {row["column_name"]: row for row in saved}, len(queries)

    def test_metrics_and_semantic_counts(self):
        _, rows, _ = self.run_profiling(4, 2)
        self.assertEqual([row["column_name"] for row in rows.values()],
                         [name for name, _, _ in COLUMNS])
        self.assertEqual({row["total_count"] for row in rows.values()}, {len(ROWS)})
        for name, expected in EXPECTED.items():
            with self.subTest(column=name):
                self.assertEqual(tuple(rows[name][field] for field in EXPECTED_FIELDS), expected)
        amount = rows["amount"]
        self.assertEqual((amount["distinct_count"], amount["type_invalid_count"],
                          amount["max_value"]), (5, 1, "10.00"))
        email = rows["e mail"]
        self.assertEqual(
            (email["null_count"], email["empty_count"], email["blank_count"],
             email["standard_count"], email["normalizable_count"], email["invalid_count"]),
            (1, 1, 2, 1, 1, 1))
        # Not format checked: NULL counts, which differ from a checked result of 0.
        self.assertIsNone(rows["a`b"]["standard_count"])
        self.assertEqual(rows["a`b"]["blank_count"], rows["a`b"]["empty_count"])

    def test_batch_size_changes_the_query_count_but_no_metric(self):
        results = []
        for sizes in ((1, 1), (4, 2), (5, 5), (100, 100)):
            with self.subTest(sizes=sizes):
                _, rows, queries = self.run_profiling(*sizes)
                self.assertEqual(
                    queries, sum(math.ceil(len(COLUMNS) / size) for size in sizes))
                results.append(rows)
        for rows in results[1:]:
            self.assertEqual(rows, results[0])

    def test_batched_records_equal_single_column_profiles(self):
        records, _, _ = self.run_profiling(4, 2)
        scoped = self.bronze.where(
            f"{profiling_runner.BRONZE_BATCH_ID_COLUMN} = '{BATCH}' AND "
            f"{profiling_runner.BRONZE_FILE_ID_COLUMN} = '{FILE}'")
        for position, (name, kind, _) in enumerate(COLUMNS, start=1):
            with self.subTest(column=name):
                record = records[position - 1]
                self.assertEqual(record, profile_column(
                    scoped, name, kind, BATCH, FILE, "schema-1", position,
                    record["profiled_at"]))


if __name__ == "__main__":
    unittest.main()
