"""DQ 저장 위치·타입 계약 테스트: Delta 미지원 ARRAY 금지, dbo 저장 경로, rule result 생성."""

import sys
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))

try:  # Fabric 밖(로컬)에는 delta 패키지가 없을 수 있다.
    import delta.tables  # noqa: F401
except ImportError:
    delta = types.ModuleType("delta")
    tables = types.ModuleType("delta.tables")
    tables.DeltaTable = object
    delta.tables = tables
    sys.modules["delta"] = delta
    sys.modules["delta.tables"] = tables

from data_pipeline.dq import dq_config, dq_orchestrator, dq_repository  # noqa: E402

DQ_RUN_ID = "11111111-2222-3333-4444-555555555555"
FILE_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
BATCH_ID = "batch-1"


class FakeWriter:
    def __init__(self, log):
        self.log = log

    def format(self, _):
        return self

    def mode(self, mode):
        self.log.append(("mode", mode))
        return self

    def option(self, *_):
        return self

    def saveAsTable(self, name):
        self.log.append(("save", name))


class FakeFrame:
    def __init__(self, log, count=2):
        self.write = FakeWriter(log)
        self._count = count

    def filter(self, *_):
        return self

    def count(self):
        return self._count


class FakeSpark:
    def __init__(self, existing=()):
        self.saved = []
        self.existing = set(existing)
        self.catalog = self

    def tableExists(self, name):
        return name in self.existing

    def createDataFrame(self, rows, schema=None):
        self.saved.append(("createDataFrame", len(rows)))
        return FakeFrame(self.saved, len(rows))

    def table(self, name):
        return FakeFrame(self.saved, 2)

    def sql(self, statement):
        self.saved.append(("sql", statement))
        return types.SimpleNamespace(collect=lambda: [("candidate",), ("dbo",)])


class StorageLocationTests(unittest.TestCase):
    def test_rule_result_table_is_in_meta_dbo(self):
        self.assertEqual(dq_config.DQ_RULE_RESULT_TABLE, "LH_MAPS_META__dbo.dq_rule_result")

    def test_run_history_table_is_in_meta_dbo(self):
        self.assertEqual(dq_config.DQ_RUN_HISTORY_TABLE, "LH_MAPS_META__dbo.dq_run_history")

    def test_empty_summaries_still_create_rule_result_table(self):
        spark = FakeSpark()
        dq_repository.save_rule_results(
            spark, [], dq_run_id=DQ_RUN_ID, attempt_no=1, file_id=FILE_ID, batch_id=BATCH_ID
        )
        self.assertIn(("save", "LH_MAPS_META__dbo.dq_rule_result"), spark.saved)

    def _run_dq(self, spark, history=None):
        frame = FakeFrame(spark.saved)
        counts = {
            "input_row_count": 2, "candidate_row_count": 2,
            "excluded_blank_row_count": 0,
        }
        summaries = [{
            "rule_id": "DQ_REPLACEMENT_CHARACTER", "rule_set_version": dq_config.RULE_SET_VERSION,
            "affected_row_count": 1, "evaluated_row_count": 2, "warning_rate": 0.5,
        }]
        with mock.patch.object(dq_orchestrator, "prepare_candidate_rows",
                               return_value=(frame, counts, summaries, {"columns": [], "details": None})),                 mock.patch.object(dq_orchestrator, "upsert_run_history", side_effect=history),                 mock.patch.object(dq_orchestrator, "F", mock.MagicMock()):
            return dq_orchestrator.run_file_dq(
                spark=spark, bronze_df=types.SimpleNamespace(columns=["a"]), pipeline_run_id="p", dq_run_id=DQ_RUN_ID,
                attempt_no=1, file_id=FILE_ID, batch_id=BATCH_ID, schema_id="s",
                schema_columns=[], inference_rows=[],
            )

    def test_candidate_and_staging_are_written_to_candidate_schema(self):
        spark = FakeSpark()
        result = self._run_dq(spark)
        saved = [e[1] for e in spark.saved if e[0] == "save"]
        silver_lh = [n for n in saved if n.startswith("LH_MAPS_SILVER__")]
        self.assertEqual(len(silver_lh), 2)  # staging + final candidate
        self.assertTrue(all(n.startswith("LH_MAPS_SILVER__candidate.candidate_file_") for n in silver_lh))
        self.assertTrue(result["table_name"].startswith("LH_MAPS_SILVER__candidate.candidate_file_"))
        self.assertIn("LH_MAPS_META__dbo.dq_rule_result", saved)
        # 규칙 결과는 Candidate 게시 전에 저장되어 실패 시 게시 상태와 어긋나지 않는다.
        self.assertLess(saved.index("LH_MAPS_META__dbo.dq_rule_result"),
                        saved.index(result["table_name"]))

    def test_dq_completion_never_creates_or_updates_silver(self):
        spark = FakeSpark()
        records = []
        self._run_dq(spark, history=lambda _s, rec: records.append(dict(rec)))
        touched = [e[1] for e in spark.saved if e[0] in {"save", "sql"}]
        self.assertFalse(any("silver_file_" in str(name) for name in touched))
        self.assertFalse(any(str(name).startswith("LH_MAPS_SILVER.dbo") for name in touched))
        self.assertEqual(records[-1]["run_status"], "SUCCEEDED")
        self.assertEqual(records[-1]["publish_status"], dq_config.CANDIDATE_PUBLISHED)

    def test_dq_with_zero_quarantine_rows_still_publishes_candidate(self):
        # 현재 DQ에는 격리 경로가 없다(격리 0건과 동일). 후보 게시는 격리 건수와 무관하다.
        spark = FakeSpark()
        result = self._run_dq(spark)
        self.assertNotIn("quarantine_table_name", result)
        self.assertEqual(result["counts"]["candidate_row_count"], 2)
        saved = [e[1] for e in spark.saved if e[0] == "save"]
        self.assertFalse(any("quarantine" in name for name in saved))
        self.assertIn(result["table_name"], saved)

    def test_candidate_schema_is_created_if_missing_before_any_candidate_write(self):
        spark = FakeSpark()
        self._run_dq(spark)
        create = ("sql", "CREATE SCHEMA IF NOT EXISTS LH_MAPS_SILVER__candidate")
        self.assertIn(create, spark.saved)
        first_candidate_write = next(
            i for i, e in enumerate(spark.saved)
            if e[0] == "save" and e[1].startswith("LH_MAPS_SILVER__candidate.")
        )
        self.assertLess(spark.saved.index(create), first_candidate_write)

    def test_original_error_survives_history_failure(self):
        spark = FakeSpark()
        calls = []

        def history(_spark, record):
            calls.append(record["run_status"])
            if record["run_status"] == "FAILED":
                raise RuntimeError("history down")

        with mock.patch.object(dq_orchestrator, "prepare_candidate_rows",
                               side_effect=ValueError("boom")), \
                mock.patch.object(dq_orchestrator, "upsert_run_history", side_effect=history):
            with self.assertRaises(ValueError) as ctx:
                dq_orchestrator.run_file_dq(
                    spark=spark, bronze_df=types.SimpleNamespace(columns=["a"]), pipeline_run_id="p", dq_run_id=DQ_RUN_ID,
                    attempt_no=1, file_id=FILE_ID, batch_id=BATCH_ID, schema_id="s",
                    schema_columns=[], inference_rows=[],
                )
        self.assertEqual(str(ctx.exception), "boom")
        self.assertEqual(calls, ["RUNNING", "FAILED"])


try:
    from pyspark.sql import SparkSession
    from pyspark.sql.types import ArrayType
    _HAS_SPARK = True
except ImportError:
    _HAS_SPARK = False


@unittest.skipUnless(_HAS_SPARK, "pyspark가 필요하다")
class WarningCodesAreNotArrayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            cls.spark = SparkSession.builder.master("local[1]").appName("dq-array").getOrCreate()
        except Exception as exc:  # Java 등 로컬 Spark 불가
            raise unittest.SkipTest(f"로컬 Spark를 시작할 수 없다: {exc}")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    @staticmethod
    def _jvm_only_functions():
        """Python worker 없이 동작하는 UDF 대체. 배열 생성·집계·JSON 변환 경로는 실제 코드 그대로다."""
        from pyspark.sql import functions as real_f

        def fake_udf(fn, _type):
            if fn.__name__ == "cleanse_for_worker":
                return lambda col: real_f.trim(col)

            def issues(col, inferred):
                replacement = real_f.when(col.contains("�"), real_f.lit("DQ_REPLACEMENT_CHARACTER"))
                fmt = real_f.when(
                    (inferred == "INTEGER") & ~col.rlike("^[+-]?[0-9]+$"),
                    real_f.lit("DQ_INFERRED_TYPE_FORMAT"),
                )
                return real_f.array_compact(real_f.array(replacement, fmt))

            return issues

        class Patched:
            def __getattr__(self, name):
                return getattr(real_f, name)

            udf = staticmethod(fake_udf)

        return Patched()

    def test_silver_has_no_array_column_and_keeps_rule_counts(self):
        from data_pipeline.dq import dq_runner
        patcher = mock.patch.object(dq_runner, "F", self._jvm_only_functions())
        patcher.start()
        self.addCleanup(patcher.stop)
        # Python worker 없이 JVM만으로 입력을 만든다.
        bronze = self.spark.sql(
            "SELECT * FROM VALUES "
            f"('{FILE_ID}', '{BATCH_ID}', 'ok', '1'), "
            f"('{FILE_ID}', '{BATCH_ID}', 'bad�', 'x') "
            "AS t(__maps_meta_file_id, __maps_meta_batch_id, name, amount)"
        )
        schema = [{"column_name": "name"}, {"column_name": "amount"}]
        inference = [{"column_name": "amount", "inference_status": "SUCCESS",
                      "inferred_data_type": "INTEGER"}]
        silver, counts, summaries, _semantic = dq_runner.prepare_candidate_rows(
            bronze, BATCH_ID, FILE_ID, schema, inference, DQ_RUN_ID
        )
        self.assertFalse(any(isinstance(f.dataType, ArrayType) for f in silver.schema.fields))
        self.assertEqual(silver.schema[dq_runner.DQ_WARNINGS_COLUMN].dataType.simpleString(), "string")
        import json
        by_name = {r["name"]: json.loads(r[dq_runner.DQ_WARNINGS_COLUMN]) for r in silver.collect()}
        self.assertEqual(by_name["ok"], [])
        self.assertEqual(sorted(by_name["bad�"]), ["DQ_INFERRED_TYPE_FORMAT", "DQ_REPLACEMENT_CHARACTER"])
        self.assertEqual({s["rule_id"]: s["affected_row_count"] for s in summaries},
                         {"DQ_INFERRED_TYPE_FORMAT": 1, "DQ_REPLACEMENT_CHARACTER": 1})
        self.assertEqual(counts["candidate_row_count"], 2)


if __name__ == "__main__":
    unittest.main()
