"""Spark-free contract tests for the inference runner and Delta repository."""

import importlib
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))


class _FakeDataFrame:
    def __init__(self, rows):
        self.rows = rows
        self.columns = list(rows[0]) if rows else []
        self.sample_args = None
        self.limit_value = None
        self.filters = []

    def filter(self, condition):
        self.filters.append(condition.clauses)
        return self

    def select(self, *columns):
        self.selected_columns = columns
        return self

    def sample(self, withReplacement, fraction, seed):
        self.sample_args = (withReplacement, fraction, seed)
        return self

    def limit(self, count):
        self.limit_value = count
        return self

    def collect(self):
        return self.rows

    def alias(self, name):
        return self

    def orderBy(self, column_name):
        self.order_column = column_name
        return self

    def count(self):
        return 1


class _FakeDeltaTable:
    last_instance = None

    @classmethod
    def forName(cls, spark, table_name):
        cls.last_instance = cls()
        cls.last_instance.table_name = table_name
        return cls.last_instance

    def alias(self, name):
        return self

    def merge(self, source, condition):
        self.condition = condition
        return self

    def whenMatchedUpdateAll(self):
        return self

    def whenNotMatchedInsertAll(self):
        return self

    def execute(self):
        self.executed = True


class _FakeColumn:
    def __init__(self, name):
        self.name = name

    def __eq__(self, value):
        return _FakePredicate([(self.name, value)])


class _FakePredicate:
    def __init__(self, clauses):
        self.clauses = clauses

    def __and__(self, other):
        return _FakePredicate(self.clauses + other.clauses)


def _install_spark_free_dependencies():
    pyspark = types.ModuleType("pyspark")
    sql = types.ModuleType("pyspark.sql")
    sql.DataFrame = _FakeDataFrame
    functions = types.ModuleType("pyspark.sql.functions")
    functions.col = _FakeColumn
    sql.functions = functions
    types_module = types.ModuleType("pyspark.sql.types")

    class _Type:
        pass

    for type_name in (
        "DoubleType", "IntegerType", "LongType", "StringType", "TimestampType"
    ):
        setattr(types_module, type_name, _Type)
    types_module.StructField = lambda *args: args
    types_module.StructType = lambda fields: fields
    sql.types = types_module
    pyspark.sql = sql

    delta = types.ModuleType("delta")
    delta_tables = types.ModuleType("delta.tables")
    delta_tables.DeltaTable = _FakeDeltaTable
    delta.tables = delta_tables
    return {
        "pyspark": pyspark,
        "pyspark.sql": sql,
        "pyspark.sql.functions": functions,
        "pyspark.sql.types": types_module,
        "delta": delta,
        "delta.tables": delta_tables,
    }


class TypeInferenceRunnerRepositoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.previous_modules = {
            name: sys.modules.get(name)
            for name in ("pyspark", "pyspark.sql", "pyspark.sql.types", "delta", "delta.tables")
        }
        with patch.dict(sys.modules, _install_spark_free_dependencies()):
            cls.runner = importlib.import_module("type_inference.inference_runner")
            cls.repository = importlib.import_module("type_inference.inference_repository")
            cls.reader = importlib.import_module("type_inference.inference_reader")

    @classmethod
    def tearDownClass(cls):
        for name, previous in cls.previous_modules.items():
            if previous is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = previous

    def test_runner_uses_one_seeded_bounded_sample_and_persists_batch_keys(self):
        bronze = _FakeDataFrame([
            {
                "amount": "12", "label": "A",
                "__maps_meta_batch_id": "batch-1", "__maps_meta_file_id": "file-1",
            },
            {
                "amount": "14.5", "label": "B",
                "__maps_meta_batch_id": "batch-1", "__maps_meta_file_id": "file-1",
            },
        ])
        spark = types.SimpleNamespace(createDataFrame=lambda rows, schema=None: rows)

        with patch.object(self.runner, "save_file_type_inference") as save:
            results = self.runner.infer_file_types(
                spark=spark,
                bronze_df=bronze,
                batch_id="batch-1",
                file_id="file-1",
                schema_id="schema-1",
                schema_info=[
                    {"column_position": 1, "column_name": "amount", "source_data_type": "STRING"},
                    {"column_position": 2, "column_name": "label", "source_data_type": "STRING"},
                ],
                sample_fraction=0.5,
                sample_seed=17,
                max_sample_rows=1,
            )

        self.assertEqual(bronze.selected_columns, ("amount", "label"))
        self.assertEqual(
            bronze.filters,
            [
                [("__maps_meta_batch_id", "batch-1")],
                [("__maps_meta_file_id", "file-1")],
            ],
        )
        self.assertEqual(bronze.sample_args, (False, 0.5, 17))
        self.assertEqual(bronze.limit_value, 1)
        self.assertEqual(len(results), 2)
        self.assertTrue(all(row["batch_id"] == "batch-1" for row in results))
        self.assertTrue(all(row["file_id"] == "file-1" for row in results))
        save.assert_called_once()

    def test_repository_merges_on_batch_file_and_column_position(self):
        record = {
            "batch_id": "batch-1",
            "file_id": "file-1",
            "schema_id": "schema-1",
            "column_position": 1,
            "column_name": "amount",
            "inferred_data_type": "INTEGER",
            "inference_status": "SUCCESS",
            "sample_count": 2,
            "sample_fraction": 0.1,
        }
        statements = []
        spark = types.SimpleNamespace(
            catalog=types.SimpleNamespace(tableExists=lambda name: True),
            createDataFrame=lambda rows, schema: _FakeDataFrame(rows),
            # A table written before semantic detection existed.
            table=lambda name: types.SimpleNamespace(columns=["batch_id", "file_id"]),
            sql=statements.append,
        )

        self.repository.save_file_type_inference(spark, [record], "meta.file_type_inference")

        self.assertEqual(len(statements), 1)
        self.assertTrue(statements[0].startswith(
            "ALTER TABLE meta.file_type_inference ADD COLUMNS (semantic_type STRING, "))
        for name in self.repository.SEMANTIC_FIELD_NAMES:
            self.assertIn(name, statements[0])

        merge = _FakeDeltaTable.last_instance
        self.assertEqual(
            merge.condition,
            "target.batch_id = source.batch_id AND target.file_id = source.file_id "
            "AND target.column_position = source.column_position",
        )
        self.assertTrue(merge.executed)

    def test_reader_filters_by_batch_and_file_and_orders_columns(self):
        result = _FakeDataFrame([])
        spark = types.SimpleNamespace(
            catalog=types.SimpleNamespace(tableExists=lambda name: True),
            table=lambda name: result,
        )

        returned = self.reader.get_file_type_inference(spark, "batch-1", "file-1")

        self.assertIs(returned, result)
        self.assertEqual(
            result.filters,
            [[("batch_id", "batch-1"), ("file_id", "file-1")]],
        )
        self.assertEqual(result.order_column, "column_position")

    def test_repository_rejects_duplicate_keys_before_saving(self):
        record = {
            "batch_id": "batch-1",
            "file_id": "file-1",
            "schema_id": "schema-1",
            "column_position": 1,
            "column_name": "amount",
            "inferred_data_type": "INTEGER",
            "inference_status": "SUCCESS",
            "sample_count": 2,
            "sample_fraction": 0.1,
        }
        with self.assertRaisesRegex(ValueError, "Duplicate inference key"):
            self.repository._validate_records([record, dict(record)])


if __name__ == "__main__":
    unittest.main()
