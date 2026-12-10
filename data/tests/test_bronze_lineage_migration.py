"""Regression checks for Bronze schema migration without a Fabric runtime."""

import ast
import unittest
from pathlib import Path


INGEST_PATH = (
    Path(__file__).resolve().parents[1]
    / "fabric"
    / "Baseline"
    / "00_bronze_load.Notebook"
    / "Resources"
    / "builtin"
    / "src"
    / "ingest"
    / "ingest.py"
)

LINEAGE_PREFIX = "__maps_meta_"
LEGACY_LINEAGE_COLUMNS = {
    name: f"{LINEAGE_PREFIX}{name}"
    for name in ("source", "dataset", "customer_name", "customer_id", "ingest_date", "batch_id")
}


def load_migration_function():
    tree = ast.parse(INGEST_PATH.read_text(encoding="utf-8"))
    function = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_migrate_legacy_lineage_columns"
    )
    namespace = {
        "LINEAGE_PREFIX": LINEAGE_PREFIX,
        "LEGACY_LINEAGE_COLUMNS": LEGACY_LINEAGE_COLUMNS,
    }
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(INGEST_PATH), "exec"), namespace)
    return namespace[function.name]


class FakeWriter:
    def __init__(self):
        self.saved_table = None
        self.partition_column = None

    def format(self, _value):
        return self

    def mode(self, _value):
        return self

    def option(self, _name, _value):
        return self

    def partitionBy(self, column):
        self.partition_column = column
        return self

    def saveAsTable(self, table):
        self.saved_table = table


class FakeFrame:
    def __init__(self, columns):
        self.columns = list(columns)
        self.write = FakeWriter()

    def withColumnRenamed(self, old, new):
        self.columns[self.columns.index(old)] = new
        return self


class FakeSpark:
    def __init__(self, columns):
        self.frame = FakeFrame(columns)
        self.catalog = self

    def tableExists(self, _table):
        return True

    def table(self, _table):
        return self.frame


class BronzeLineageMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.migrate = staticmethod(load_migration_function())

    def test_current_table_preserves_source_customer_columns_on_rerun(self):
        columns = ["customer_name", "customer_id", *LEGACY_LINEAGE_COLUMNS.values()]
        spark = FakeSpark(columns)

        self.migrate(spark, "bronze_inbound_consultation")

        self.assertEqual(spark.frame.columns, columns)
        self.assertIsNone(spark.frame.write.saved_table)

    def test_mixed_metadata_fails_before_overwriting_source_columns(self):
        spark = FakeSpark(["customer_name", "customer_id", "__maps_meta_batch_id"])

        with self.assertRaisesRegex(ValueError, "혼재"):
            self.migrate(spark, "bronze_inbound_consultation")

        self.assertIsNone(spark.frame.write.saved_table)

    def test_legacy_table_is_migrated_once(self):
        spark = FakeSpark(["source", "batch_id", "ingest_date"])

        self.migrate(spark, "bronze_inbound_consultation")

        self.assertEqual(spark.frame.write.saved_table, "bronze_inbound_consultation")
        self.assertEqual(spark.frame.write.partition_column, "__maps_meta_ingest_date")
        self.assertIn("__maps_meta_batch_id", spark.frame.columns)


if __name__ == "__main__":
    unittest.main()
