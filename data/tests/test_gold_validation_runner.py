import importlib.util
import sys
import types
import unittest
from pathlib import Path


RUNNER_PATH = (
    Path(__file__).parents[1]
    / "fabric"
    / "Baseline"
    / "04_gold_validation_run.Notebook"
    / "Resources"
    / "builtin"
    / "gold_validation_runner.py"
)


class PkValuesToRefreshTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if hasattr(PkValuesToRefreshTests, "runner"):
            cls.runner = PkValuesToRefreshTests.runner
            return
        # These tests exercise the pure PK selection helper; Fabric's PySpark runtime is
        # not required to import the module for this unit test.
        if importlib.util.find_spec("pyspark") is None:
            pyspark = types.ModuleType("pyspark")
            sql = types.ModuleType("pyspark.sql")
            sql.Column = sql.DataFrame = sql.SparkSession = sql.Window = type("SparkStub", (), {})
            sql.functions = types.ModuleType("pyspark.sql.functions")
            pyspark.sql = sql
            sys.modules.update(
                {
                    "pyspark": pyspark,
                    "pyspark.sql": sql,
                    "pyspark.sql.functions": sql.functions,
                }
            )
        sys.path.insert(0, str(RUNNER_PATH.parent))
        spec = importlib.util.spec_from_file_location("gold_validation_runner", RUNNER_PATH)
        cls.runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.runner)

    def test_pk_that_changes_from_pass_to_fail_is_in_refresh_set(self):
        self.assertEqual(self.runner._pk_values_to_refresh([], [101]), [101])

    def test_passed_pk_is_refreshed_once(self):
        self.assertEqual(self.runner._pk_values_to_refresh([101], []), [101])
        self.assertEqual(self.runner._pk_values_to_refresh([101], [101]), [101])

    def test_pk_absent_from_this_run_is_not_in_refresh_set(self):
        self.assertEqual(self.runner._pk_values_to_refresh([], []), [])

    def test_null_failed_pk_is_not_sent_to_gold_delete(self):
        self.assertEqual(self.runner._pk_values_to_refresh([], [None]), [])


class BatchesToRefreshTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        PkValuesToRefreshTests.setUpClass()
        cls.runner = PkValuesToRefreshTests.runner

    def test_batch_with_only_passed_rows_is_refreshed(self):
        self.assertEqual(
            self.runner._batches_to_refresh([("ERP", "batch-1")], []),
            [("ERP", "batch-1")],
        )

    def test_passed_and_failed_batches_are_deduplicated(self):
        self.assertEqual(
            self.runner._batches_to_refresh(
                [("ERP", "batch-1"), ("CRM", "batch-2")],
                [("ERP", "batch-1"), ("WMS", "batch-3")],
            ),
            [("ERP", "batch-1"), ("CRM", "batch-2"), ("WMS", "batch-3")],
        )


if __name__ == "__main__":
    unittest.main()
