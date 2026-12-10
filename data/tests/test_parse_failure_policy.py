"""파싱 실패 정책 테스트: 파싱 불가 CSV는 Bronze에서 파일(배치) 단위로 실패하고 DQ에는 도달하지 않는다.

DQ에는 parse Quarantine 저장 경로가 없다. corrupt-record 열이 보이면 조용히 통과시키지 않고
DQ_INPUT_VALIDATION 단계에서 실패한다.
"""

import importlib
import json
import shutil
import sys
import tempfile
import types
import uuid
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

from data_pipeline.dq import dq_orchestrator, dq_runner  # noqa: E402

try:
    from pyspark.sql import SparkSession
    _HAS_PYSPARK = True
except ImportError:
    _HAS_PYSPARK = False

BATCH_ID = "11111111-2222-3333-4444-555555555555"
CUSTOMER_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
DQ_RUN_ID = "11111111-2222-3333-4444-555555555555"
FILE_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"

BRONZE_NOTEBOOKS = {
    "deployed": ROOT / "fabric/Data_Pipeline_Validation/001_bronze_load.Notebook/Resources/builtin",
    "dev": ROOT / "fabric/Development_bolyun/00_bronze_load Copy_blk.Notebook/Resources/builtin",
}
GOOD_CSV = "a,b,c\n1,2,3\n4,5,6\n"
BAD_CSV = 'a,b,c\n1,2,3\n4,5\n6,7,8,9\n"x,y,z\n'  # 열 수 불일치 + 닫히지 않은 따옴표


def _load_ingest(builtin, real_pyspark):
    """bronze_load.ingest를 불러온다. real_pyspark가 아니면 pyspark를 stub 처리한다."""
    for name in [n for n in sys.modules if n == "bronze_load" or n.startswith("bronze_load.")]:
        del sys.modules[name]
    stubs = {}
    if not real_pyspark:
        pyspark = types.ModuleType("pyspark")
        sql = types.ModuleType("pyspark.sql")
        sql.functions = types.ModuleType("pyspark.sql.functions")
        pyspark.sql = sql
        stubs = {"pyspark": pyspark, "pyspark.sql": sql, "pyspark.sql.functions": sql.functions}
    sys.path.insert(0, str(builtin))
    try:
        with mock.patch.dict(sys.modules, stubs):
            return importlib.import_module("bronze_load.ingest")
    finally:
        sys.path.remove(str(builtin))


# ---------------------------------------------------------------- Bronze (실제 Spark)


@unittest.skipUnless(_HAS_PYSPARK, "pyspark가 필요하다")
class BronzeCsvParsingWithRealSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            cls.spark = (
                SparkSession.builder.master("local[1]")
                .config("spark.ui.enabled", "false")
                .appName("parse-policy")
                .getOrCreate()
            )
        except Exception as exc:  # Java 등 로컬 Spark 불가
            raise unittest.SkipTest(f"로컬 Spark를 시작할 수 없다: {exc}")
        cls.tmp = Path(tempfile.mkdtemp(prefix="parse-policy-"))
        (cls.tmp / "good.csv").write_text(GOOD_CSV, encoding="utf-8")
        (cls.tmp / "bad.csv").write_text(BAD_CSV, encoding="utf-8")
        (cls.tmp / "header_only.csv").write_text("a,b,c\n", encoding="utf-8")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_count_alone_does_not_detect_malformed_rows(self):
        """FAILFAST 설정만으로는 count()가 오류를 내지 않는다는 근거(그래서 전체 파싱 검증이 필요하다)."""
        df = (self.spark.read.option("header", "true").option("mode", "FAILFAST")
              .option("inferSchema", "false").csv(str(self.tmp / "bad.csv")))
        self.assertGreater(df.count(), 0)  # 예외 없이 성공
        with self.assertRaises(Exception):
            df.collect()  # 모든 열을 실제로 파싱하면 실패

    def test_good_csv_loads_for_both_bronze_copies(self):
        for label, builtin in BRONZE_NOTEBOOKS.items():
            with self.subTest(notebook=label):
                ingest = _load_ingest(builtin, real_pyspark=True)
                df, rows = ingest._load_csv(self.spark, str(self.tmp / "good.csv"))
                self.assertEqual(rows, 2)
                self.assertEqual(df.columns, ["a", "b", "c"])
                self.assertNotIn("_corrupt_record", df.columns)
                self.assertNotIn("__maps_corrupt_record", df.columns)

    def test_malformed_csv_fails_the_file_instead_of_dropping_rows(self):
        for label, builtin in BRONZE_NOTEBOOKS.items():
            with self.subTest(notebook=label):
                ingest = _load_ingest(builtin, real_pyspark=True)
                with self.assertRaises(ValueError) as ctx:
                    ingest._load_csv(self.spark, str(self.tmp / "bad.csv"))
                self.assertIn("bad.csv", str(ctx.exception))
                self.assertIn("FAILFAST", str(ctx.exception))

    def test_header_only_csv_still_fails_as_empty(self):
        for label, builtin in BRONZE_NOTEBOOKS.items():
            with self.subTest(notebook=label):
                ingest = _load_ingest(builtin, real_pyspark=True)
                with self.assertRaises(ValueError) as ctx:
                    ingest._load_csv(self.spark, str(self.tmp / "header_only.csv"))
                self.assertIn("빈 CSV", str(ctx.exception))


# ---------------------------------------------------------------- Bronze (배치 원자성, Fake)


class _NoopWriter:
    def __init__(self, frame):
        self.frame = frame

    def format(self, _value):
        return self

    def mode(self, _value):
        return self

    def option(self, *_):
        return self

    def save(self):
        if self.frame.malformed:
            raise RuntimeError("Malformed CSV record")

    def saveAsTable(self, table):
        self.frame.events.append(("save", table))


class _Frame:
    def __init__(self, events, malformed=False):
        self.events = events
        self.malformed = malformed
        self.columns = ["a"]
        self.write = _NoopWriter(self)

    def count(self):
        return 2  # 깨진 파일에서도 count()는 성공한다(실제 Spark 동작).

    def withColumn(self, *_):
        return self

    def withColumnRenamed(self, *_):
        return self


class _Reader:
    def __init__(self, events):
        self.events = events

    def option(self, *_):
        return self

    def csv(self, path):
        return _Frame(self.events, malformed="bad" in path)


class _Spark:
    def __init__(self):
        self.events = []
        self.read = _Reader(self.events)
        self.catalog = types.SimpleNamespace(listTables=lambda *a, **k: [])

    def sql(self, statement):
        self.events.append(("sql", statement))

    def table(self, name):
        return _Frame(self.events)


def _manifest(files):
    """웹 백엔드가 전달하는 files 매개변수(JSON)를 만든다."""
    return json.dumps([
        {"file_id": str(uuid.UUID(int=index + 1)), "file_name": name}
        for index, (name, _path) in enumerate(files)
    ])


class BronzeBatchAtomicityTests(unittest.TestCase):
    def _run(self, builtin, files):
        ingest = _load_ingest(builtin, real_pyspark=False)
        spark = _Spark()
        sql_funcs = types.SimpleNamespace(lit=lambda v: v)
        with mock.patch.object(ingest, "_list_csv_files", return_value=files), \
                mock.patch.object(ingest, "_assign_record_ids", side_effect=lambda df, _file_id: df), \
                mock.patch.object(ingest, "F", sql_funcs):
            try:
                ingest.ingest_batch_csvs(
                    spark, object(), "cust", CUSTOMER_ID, "2026-11-19", BATCH_ID, "run-1",
                    _manifest(files),
                )
                error = None
            except Exception as exc:  # noqa: BLE001
                error = exc
        return spark, error

    def test_bad_file_in_batch_writes_no_table_for_either_bronze_copy(self):
        files = [("a_good.csv", "Files/landing/a_good.csv"), ("b_bad.csv", "Files/landing/b_bad.csv")]
        for label, builtin in BRONZE_NOTEBOOKS.items():
            with self.subTest(notebook=label):
                spark, error = self._run(builtin, files)
                self.assertIsInstance(error, ValueError)
                self.assertIn("b_bad.csv", str(error))
                self.assertEqual([e for e in spark.events if e[0] in {"save", "sql"}], [])

    def test_all_good_batch_writes_every_table(self):
        files = [("a.csv", "Files/landing/a.csv"), ("b.csv", "Files/landing/b.csv")]
        for label, builtin in BRONZE_NOTEBOOKS.items():
            with self.subTest(notebook=label):
                spark, error = self._run(builtin, files)
                self.assertIsNone(error)
                self.assertEqual(len([e for e in spark.events if e[0] == "save"]), 2)


# ---------------------------------------------------------------- Bronze 실패 후 DQ 미실행


class BronzeFailureStopsPipelineTests(unittest.TestCase):
    def _activities(self, relative):
        content = json.loads((ROOT / relative).read_text(encoding="utf-8"))
        found = {}

        def walk(items):
            for item in items:
                found[item["name"]] = item
                walk(item.get("typeProperties", {}).get("activities", []))

        walk(content["properties"]["activities"])
        return found

    def test_dq_runs_only_after_bronze_succeeds(self):
        acts = self._activities(
            "fabric/Development_bolyun/PL_BRONZE_LOAD Test.DataPipeline/pipeline-content.json"
        )
        foreach_deps = acts["ForEach_File"]["dependsOn"]
        self.assertEqual(
            [(d["activity"], d["dependencyConditions"]) for d in foreach_deps],
            [("Bronze_Load", ["Succeeded"])],
        )
        for name, upstream in (
            ("Data_Type_inference", "Schema_Management"),
            ("Technical_DQ", "Data_Type_inference"),
        ):
            self.assertEqual(
                [(d["activity"], d["dependencyConditions"]) for d in acts[name]["dependsOn"]],
                [(upstream, ["Succeeded"])],
            )

    def test_bronze_failure_leaves_no_dq_history(self):
        """Bronze 실패는 Fabric 실행 상태로만 남고, DQ 실행 이력은 DQ를 실제 시도했을 때만 생긴다."""
        ingest = _load_ingest(BRONZE_NOTEBOOKS["dev"], real_pyspark=False)
        with mock.patch.object(dq_orchestrator, "upsert_run_history") as history, \
                mock.patch.object(ingest, "_list_csv_files", return_value=[("b_bad.csv", "Files/landing/b_bad.csv")]), \
                mock.patch.object(ingest, "_assign_record_ids", side_effect=lambda df, _file_id: df), \
                mock.patch.object(ingest, "F", types.SimpleNamespace(lit=lambda v: v)):
            with self.assertRaises(ValueError):
                ingest.ingest_batch_csvs(
                    _Spark(), object(), "cust", CUSTOMER_ID, "2026-11-19", BATCH_ID, "run-1",
                    _manifest([("b_bad.csv", "")]),
                )
        history.assert_not_called()


# ---------------------------------------------------------------- DQ: parse Quarantine 없음


class _Columns:
    def __init__(self, columns):
        self.columns = columns


class DqHasNoParseQuarantineTests(unittest.TestCase):
    def test_unsupported_corrupt_record_columns_are_rejected(self):
        for name in ("_corrupt_record", "__maps_corrupt_record"):
            with self.subTest(column=name):
                with self.assertRaises(ValueError) as ctx:
                    dq_runner.ensure_no_corrupt_record_column(["a", name])
                self.assertIn("FAILFAST", str(ctx.exception))

    def test_normal_columns_are_accepted(self):
        dq_runner.ensure_no_corrupt_record_column(["a", "__maps_meta_file_id"])

    def test_prepare_candidate_rows_rejects_corrupt_column_before_reading_data(self):
        bronze = mock.MagicMock()
        bronze.columns = ["__maps_meta_file_id", "__maps_meta_batch_id", "a", "_corrupt_record"]
        with self.assertRaises(ValueError):
            dq_runner.prepare_candidate_rows(bronze, "b", "f", [{"column_name": "a"}], [], DQ_RUN_ID)
        bronze.filter.assert_not_called()  # 행을 하나도 읽거나 격리하지 않았다.

    def test_run_file_dq_fails_at_input_validation_without_writing_anything(self):
        bronze = _Columns(["__maps_meta_file_id", "__maps_meta_batch_id", "a", "_corrupt_record"])
        spark = mock.MagicMock()
        records = []
        with mock.patch.object(dq_orchestrator, "upsert_run_history",
                               side_effect=lambda _s, rec: records.append(dict(rec))):
            with self.assertRaises(ValueError):
                dq_orchestrator.run_file_dq(
                    spark=spark, bronze_df=bronze, pipeline_run_id="p", dq_run_id=DQ_RUN_ID,
                    attempt_no=1, file_id=FILE_ID, batch_id=BATCH_ID, schema_id="s",
                    schema_columns=[{"column_name": "a"}], inference_rows=[],
                )
        self.assertEqual([r["run_status"] for r in records], ["RUNNING", "FAILED"])
        self.assertEqual(records[-1]["failed_stage"], "DQ_INPUT_VALIDATION")
        self.assertEqual(records[-1]["publish_status"], "NOT_PUBLISHED")
        # 어떤 Delta 테이블도 만들지 않았다(candidate/Silver, 빈 quarantine 테이블 포함).
        self.assertFalse(any("saveAsTable" in str(call) for call in spark.mock_calls))

    def test_dq_code_has_no_parse_quarantine_storage(self):
        for path in (
            ROOT / "src/data_pipeline/dq/dq_orchestrator.py",
            ROOT / "src/data_pipeline/dq/dq_runner.py",
            ROOT / "fabric/Development_bolyun/005_dq_run_blk.Notebook/notebook-content.py",
        ):
            text = path.read_text(encoding="utf-8")
            self.assertNotIn("dq_parse_quarantine", text, path.name)
            self.assertNotIn("parse_quarantine_row_count", text, path.name)
            self.assertNotIn("SILVER.quarantine", text, path.name)

    def test_returned_counts_have_no_quarantine_entry(self):
        spark = mock.MagicMock()
        frame = mock.MagicMock()
        frame.count.return_value = 2
        counts = {"input_row_count": 2, "candidate_row_count": 2, "excluded_blank_row_count": 0}
        spark.table.return_value = frame
        frame.filter.return_value = frame
        with mock.patch.object(dq_orchestrator, "prepare_candidate_rows",
                               return_value=(frame, counts, [], {"columns": [], "details": None})), \
                mock.patch.object(dq_orchestrator, "upsert_run_history"), \
                mock.patch.object(dq_orchestrator, "save_rule_results"), \
                mock.patch.object(dq_orchestrator, "F", mock.MagicMock()):
            result = dq_orchestrator.run_file_dq(
                spark=spark, bronze_df=_Columns(["a"]), pipeline_run_id="p", dq_run_id=DQ_RUN_ID,
                attempt_no=1, file_id=FILE_ID, batch_id=BATCH_ID, schema_id="s",
                schema_columns=[], inference_rows=[],
            )
        self.assertNotIn("quarantine_table_name", result)
        saved = [c.args[0] for c in frame.write.format.return_value.mode.return_value
                 .option.return_value.saveAsTable.call_args_list]
        self.assertTrue(saved)
        self.assertTrue(all(name.startswith("LH_MAPS_SILVER__candidate.") for name in saved))


if __name__ == "__main__":
    unittest.main()
