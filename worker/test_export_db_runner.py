# 2026-12-24(목) [대상 DB 내보내기의 입력 검증과 오류 코드를 확인하려고] 파일 추가
import json
import os
from unittest import TestCase
from unittest.mock import Mock, patch

import export_db_runner as runner

TARGET = "6f1a0c2e-0000-4000-8000-000000000001"
DDL = "CREATE TABLE customer (ID int, EXPORTED_AT timestamp(0) NULL)"
ENTRY = {"engine": "postgresql", "host": "db", "port": 5432, "database": "d", "user": "u", "password": "p"}


def payload(**changes):
    return {"targetId": TARGET, "tableName": "customer", "schemaDdl": DDL, "exportedAt": "2026-12-24 22:00:00", **changes}


def configured(value):
    return patch.dict(os.environ, {"MAPS_EXPORT_TARGETS": json.dumps(value)})


class ValidateTests(TestCase):
    def test_accepts_a_well_formed_request(self):
        runner.validate(payload())
        runner.validate(payload(schemaDdl=None))

    def test_rejects_bad_requests(self):
        for changes in (
            {"targetId": TARGET.upper()},
            {"tableName": "customer; drop table x"},
            {"tableName": "1customer"},
            {"exportedAt": "2026-12-24T22:00:00"},
            {"schemaDdl": "CREATE TABLE customer (a int); DROP TABLE x"},
            {"schemaDdl": "CREATE TABLE customer (a int) -- x"},
            {"schemaDdl": "CREATE TABLE other (a int)"},
            {"schemaDdl": "DROP TABLE customer"},
            {"schemaDdl": "CREATE TABLE customer (" + "a int," * 2000 + "b int)"},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                runner.validate(payload(**changes))


class TargetTests(TestCase):
    def code(self, call):
        with self.assertRaises(runner.ExportError) as caught:
            call()
        return caught.exception.code

    def test_unknown_target(self):
        with configured({}):
            self.assertEqual(self.code(lambda: runner.target_for(TARGET)), "export_target_not_configured")

    def test_unsupported_engine(self):
        with configured({TARGET: {**ENTRY, "engine": "mysql"}}):
            self.assertEqual(self.code(lambda: runner.target_for(TARGET)), "export_target_not_configured")

    def test_incomplete_target(self):
        with configured({TARGET: {**ENTRY, "password": ""}}):
            self.assertEqual(self.code(lambda: runner.target_for(TARGET)), "export_target_incomplete")

    def test_invalid_json(self):
        with patch.dict(os.environ, {"MAPS_EXPORT_TARGETS": "{broken"}):
            self.assertEqual(self.code(lambda: runner.target_for(TARGET)), "export_targets_invalid")

    def test_configured_target(self):
        with configured({TARGET: ENTRY}):
            self.assertEqual(runner.target_for(TARGET)["host"], "db")


class RunTests(TestCase):
    def spark(self, columns, exists=True):
        spark = Mock()
        spark.catalog.tableExists.return_value = exists
        spark.table.return_value.schema.fields = []
        spark.table.return_value.select.return_value.columns = columns
        return spark

    def code(self, spark):
        with configured({TARGET: ENTRY}), self.assertRaises(runner.ExportError) as caught:
            runner.run(spark, payload(), "job", {})
        return caught.exception.code

    def test_missing_gold_table(self):
        self.assertEqual(self.code(self.spark(["ID"], exists=False)), "export_gold_table_missing")

    def test_reserved_column(self):
        spark = self.spark(["ID", "exported_at"])
        self.assertEqual(self.code(spark), "export_column_reserved")
