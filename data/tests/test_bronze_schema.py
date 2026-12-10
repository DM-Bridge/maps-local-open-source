"""Bronze 테이블이 LH_MAPS_Bronze.dbo 스키마에 저장되는지 Fabric 없이 검증한다."""

import importlib
import json
import sys
import types
import unittest
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
DEV = ROOT / "fabric" / "Development_bolyun"
BUILTIN = DEV / "00_bronze_load Copy_blk.Notebook" / "Resources" / "builtin"
BATCH_ID = "11111111-2222-3333-4444-555555555555"
CUSTOMER_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
FILE_IDS = {"a.csv": "0b6f1c1e-3d2a-4c5b-9e7f-1a2b3c4d5e6f"}


def _load_ingest():
    pyspark = types.ModuleType("pyspark")
    sql = types.ModuleType("pyspark.sql")
    sql.functions = types.ModuleType("pyspark.sql.functions")
    pyspark.sql = sql
    stubs = {
        "pyspark": pyspark,
        "pyspark.sql": sql,
        "pyspark.sql.functions": sql.functions,
    }
    for name in [n for n in sys.modules if n == "bronze_load" or n.startswith("bronze_load.")]:
        del sys.modules[name]
    sys.path.insert(0, str(BUILTIN))
    try:
        with mock.patch.dict(sys.modules, stubs):
            return importlib.import_module("bronze_load.ingest")
    finally:
        sys.path.remove(str(BUILTIN))


class FakeWriter:
    def __init__(self, events):
        self.events = events

    def format(self, _value):
        return self

    def mode(self, _value):
        return self

    def option(self, _name, _value):
        return self

    def saveAsTable(self, table):
        self.events.append(("save", table))


class FakeFrame:
    def __init__(self, events, columns=()):
        self.columns = list(columns)
        self.write = FakeWriter(events)


class FakeSpark:
    def __init__(self, existing_tables=(), existing_columns=()):
        self.events = []
        self.catalog = self
        self._existing = existing_tables
        self._columns = existing_columns

    def sql(self, statement):
        self.events.append(("sql", statement))

    def listTables(self, db_name=None):
        self.events.append(("list", db_name))
        return [types.SimpleNamespace(name=name) for name in self._existing]

    def table(self, identifier):
        self.events.append(("table", identifier))
        return FakeFrame(self.events, self._columns)


class BronzeSchemaIngestTest(unittest.TestCase):
    def setUp(self):
        self.ingest = _load_ingest()

    def _run(self, spark, files=(("a.csv", "Files/landing/a.csv", None),), manifest=None):
        if manifest is None:
            manifest = json.dumps(
                [{"file_id": FILE_IDS[name], "file_name": name} for name, *_ in files]
            )
        ingest = self.ingest
        with mock.patch.object(ingest, "_list_landing_files", return_value=list(files)), \
                mock.patch.object(ingest, "_load_csv",
                                  side_effect=lambda *_: (FakeFrame(spark.events), 3)),                 mock.patch.object(ingest, "_assign_record_ids",
                                  side_effect=lambda df, _file_id: df), \
                mock.patch.object(ingest, "_add_lineage_columns",
                                  side_effect=lambda df, _meta: df):
            return ingest.ingest_batch_csvs(
                spark, object(), "cust", CUSTOMER_ID, "2026-11-19", BATCH_ID, "run-1",
                manifest,
            )

    def test_saves_to_bronze_database_and_creates_it_first(self):
        spark = FakeSpark()
        result = self._run(spark)

        table = f"bronze_file_{FILE_IDS['a.csv'].replace('-', '')}"
        self.assertIn(("save", f"`LH_MAPS_Bronze__dbo`.`{table}`"), spark.events)
        create = ("sql", "CREATE SCHEMA IF NOT EXISTS `LH_MAPS_Bronze__dbo`")
        self.assertIn(create, spark.events)
        self.assertLess(spark.events.index(create), spark.events.index(("save", f"`LH_MAPS_Bronze__dbo`.`{table}`")))
        self.assertFalse(any("`bronze`" in str(event) for event in spark.events))
        self.assertEqual(result[0]["table"], f"dbo.{table}")

    def test_table_name_rule_is_unchanged(self):
        spark = FakeSpark()
        self._run(spark)
        saved = [e[1] for e in spark.events if e[0] == "save"][0]
        self.assertRegex(saved, r"^`LH_MAPS_Bronze__dbo`.`bronze_file_[0-9a-f]{32}`$")

    def test_invalid_batch_changes_nothing(self):
        spark = FakeSpark()
        with self.assertRaises(ValueError):
            self.ingest.ingest_batch_csvs(
                spark, object(), "cust", CUSTOMER_ID, "bad-date", BATCH_ID, "run-1", "[]",
            )
        self.assertEqual(spark.events, [])

    def test_stale_cleanup_is_scoped_to_dbo_schema(self):
        meta = self.ingest.LINEAGE_PREFIX
        stale = "bronze_file_" + "0" * 32
        spark = FakeSpark(
            existing_tables=[stale, "unrelated_table"],
            existing_columns=[f"{meta}batch_id", f"{meta}file_id"],
        )
        self._run(spark)

        self.assertIn(("list", "LH_MAPS_Bronze__dbo"), spark.events)
        self.assertIn(("table", f"`LH_MAPS_Bronze__dbo`.`{stale}`"), spark.events)
        deletes = [e[1] for e in spark.events if e[0] == "sql" and e[1].startswith("DELETE")]
        self.assertEqual(len(deletes), 1)
        self.assertTrue(deletes[0].startswith(f"DELETE FROM `LH_MAPS_Bronze__dbo`.`{stale}` "))

    def test_identifier_quotes_schema_and_table_separately(self):
        identifier = self.ingest._bronze_table_identifier("we`ird.name")
        self.assertEqual(identifier, "`LH_MAPS_Bronze__dbo`.`we``ird.name`")


class BronzeConsumersUseDboSchemaTest(unittest.TestCase):
    NOTEBOOKS = (
        "001_schema_management_blk",
        "002_canonical_loading_blk",
        "003_type_inference_blk",
        "004_profiling_blk",
        "005_dq_run_blk",
    )

    def test_consumer_notebooks_read_from_dbo_schema(self):
        for name in self.NOTEBOOKS:
            content = (DEV / f"{name}.Notebook" / "notebook-content.py").read_text(
                encoding="utf-8"
            )
            with self.subTest(notebook=name):
                self.assertIn(
                    "`{BRONZE_LAKEHOUSE_NAME}__{BRONZE_SCHEMA}`.`{bronze_table_name}`",
                    content,
                )
                self.assertNotRegex(content, r"BRONZE_LAKEHOUSE_NAME\}\.dbo")

    def test_bronze_schema_constant_is_consistent(self):
        paths = [ROOT / "src/data_pipeline/common/config.py"]
        for name in self.NOTEBOOKS:
            builtin = DEV / f"{name}.Notebook" / "Resources" / "builtin"
            paths += list(builtin.glob("common/config.py"))
            paths += list(builtin.glob("profiling/profiling_runner.py"))
        for path in paths:
            with self.subTest(path=str(path.relative_to(ROOT))):
                text = path.read_text(encoding="utf-8")
                self.assertRegex(text, r'(?m)^BRONZE_SCHEMA = "dbo"\s*$')

        settings = (BUILTIN / "bronze_load" / "settings.py").read_text(encoding="utf-8")
        self.assertRegex(settings, r'(?m)^BRONZE_SCHEMA = "dbo"\s*$')


if __name__ == "__main__":
    unittest.main()
