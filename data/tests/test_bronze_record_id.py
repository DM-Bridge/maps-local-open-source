"""`__maps_meta_record_id`(A안) 검증: 같은 file_id + 같은 CSV는 항상 같은 행 ID를 만든다.

ID = UUIDv5(고정 네임스페이스, f"{file_id}:{record_ordinal}"). record_ordinal은 헤더를 제외한 CSV
논리 레코드 순번(1부터)이며 따옴표 안 줄바꿈은 한 레코드다. 로컬 Spark(Java 17 + pyspark)가 필요하며
없으면 건너뛴다. 배포용 Bronze와 개발용 Bronze 사본을 모두 검사한다.
"""

import importlib
import os
import shutil
import sys
import tempfile
import types
import unittest
import uuid
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
# 로컬(특히 Windows)에서 Spark worker가 이 인터프리터로 Python을 시작하도록 한다.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
sys.path.insert(0, str(ROOT / "src"))

try:  # Fabric 밖(로컬)에는 delta 패키지가 없을 수 있다.
    import delta.tables  # noqa: F401
except ImportError:
    _delta = types.ModuleType("delta")
    _tables = types.ModuleType("delta.tables")
    _tables.DeltaTable = object
    _delta.tables = _tables
    sys.modules["delta"] = _delta
    sys.modules["delta.tables"] = _tables

try:
    from pyspark.sql import SparkSession
    _HAS_PYSPARK = True
except ImportError:
    _HAS_PYSPARK = False

BRONZE_NOTEBOOKS = {
    "deployed": ROOT / "fabric/Data_Pipeline_Validation/001_bronze_load.Notebook/Resources/builtin",
    "dev": ROOT / "fabric/Development_bolyun/00_bronze_load Copy_blk.Notebook/Resources/builtin",
}
FILE_A = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
FILE_B = "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
BATCH_ID = "11111111-2222-3333-4444-555555555555"
CUSTOMER_ID = "cccccccc-bbbb-cccc-dddd-eeeeeeeeeeee"
RECORD_ID = "__maps_meta_record_id"


def _load_ingest(builtin):
    for name in [n for n in sys.modules if n == "bronze_load" or n.startswith("bronze_load.")]:
        del sys.modules[name]
    sys.path.insert(0, str(builtin))
    try:
        return importlib.import_module("bronze_load.ingest")
    finally:
        sys.path.remove(str(builtin))


def _expected_id(file_id, ordinal):
    namespace = uuid.uuid5(uuid.NAMESPACE_URL, "urn:maps:bronze:record-id:v1")
    return str(uuid.uuid5(namespace, f"{file_id}:{ordinal}"))


class RecordIdFunctionTests(unittest.TestCase):
    def test_fixed_namespace_and_format_for_both_copies(self):
        for label, builtin in BRONZE_NOTEBOOKS.items():
            with self.subTest(notebook=label):
                ingest = _load_ingest(builtin)
                self.assertEqual(ingest.RECORD_ID_NAMESPACE, "d0611699-a903-5a6e-a56d-1fc2c7687602")
                self.assertEqual(
                    ingest.RECORD_ID_NAMESPACE,
                    str(uuid.uuid5(uuid.NAMESPACE_URL, "urn:maps:bronze:record-id:v1")),
                )
                value = ingest.record_id_for(FILE_A, 1)
                self.assertEqual(value, _expected_id(FILE_A, 1))
                self.assertEqual(uuid.UUID(value).version, 5)
                self.assertIsInstance(value, str)
                self.assertEqual(ingest.RECORD_ID_COLUMN, RECORD_ID)

    def test_ordinal_and_file_id_change_the_id(self):
        ingest = _load_ingest(BRONZE_NOTEBOOKS["deployed"])
        self.assertNotEqual(ingest.record_id_for(FILE_A, 1), ingest.record_id_for(FILE_A, 2))
        self.assertNotEqual(ingest.record_id_for(FILE_A, 1), ingest.record_id_for(FILE_B, 1))
        self.assertEqual(ingest.record_id_for(FILE_A, 7), ingest.record_id_for(FILE_A, 7))

    def test_deployed_and_dev_copies_are_identical(self):
        a = (BRONZE_NOTEBOOKS["deployed"] / "bronze_load/ingest.py").read_bytes()
        b = (BRONZE_NOTEBOOKS["dev"] / "bronze_load/ingest.py").read_bytes()
        self.assertEqual(a, b)


@unittest.skipUnless(_HAS_PYSPARK, "pyspark가 필요하다")
class RecordIdWithRealSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            cls.spark = (
                SparkSession.builder.master("local[2]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .appName("record-id")
                .getOrCreate()
            )
        except Exception as exc:  # Java 등 로컬 Spark 불가
            raise unittest.SkipTest(f"로컬 Spark를 시작할 수 없다: {exc}")
        cls.tmp = Path(tempfile.mkdtemp(prefix="record-id-"))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def _csv(self, name, text):
        path = self.tmp / name
        path.write_bytes(text.encode("utf-8"))
        return str(path)

    def _bronze(self, ingest, path, file_id):
        """Bronze 적재 경로(파싱 → 순번 확정 → lineage 컬럼)를 Delta 쓰기 직전까지 실행한다."""
        df, _count = ingest._load_csv(self.spark, path)
        df = ingest._assign_record_ids(df, file_id)
        return ingest._add_lineage_columns(df, {
            "file_id": file_id, "source_file_name": Path(path).name, "customer_name": "cust",
            "customer_id": CUSTOMER_ID, "ingest_date": "2026-11-19", "batch_id": BATCH_ID,
        })

    def _rows(self, ingest, path, file_id):
        return [row.asDict() for row in self._bronze(ingest, path, file_id).collect()]

    def _each_copy(self):
        for label, builtin in BRONZE_NOTEBOOKS.items():
            with self.subTest(notebook=label):
                yield _load_ingest(builtin)

    def test_same_file_id_and_csv_give_same_ids_in_record_order(self):
        path = self._csv("basic.csv", "a,b\nx,1\ny,2\nz,3\n")
        for ingest in self._each_copy():
            first = self._rows(ingest, path, FILE_A)
            second = self._rows(ingest, path, FILE_A)
            self.assertEqual([r["a"] for r in first], ["x", "y", "z"])
            self.assertEqual([r[RECORD_ID] for r in first], [_expected_id(FILE_A, n) for n in (1, 2, 3)])
            self.assertEqual([r[RECORD_ID] for r in first], [r[RECORD_ID] for r in second])

    def test_header_is_excluded_and_first_data_record_is_one(self):
        path = self._csv("header.csv", "a,b\nonly,row\n")
        for ingest in self._each_copy():
            rows = self._rows(ingest, path, FILE_A)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0][RECORD_ID], _expected_id(FILE_A, 1))
            self.assertNotEqual(rows[0][RECORD_ID], _expected_id(FILE_A, 0))

    def test_identical_rows_get_different_ids(self):
        path = self._csv("dup.csv", "a,b\nsame,1\nsame,1\nsame,1\n")
        for ingest in self._each_copy():
            ids = [r[RECORD_ID] for r in self._rows(ingest, path, FILE_A)]
            self.assertEqual(len(ids), 3)
            self.assertEqual(len(set(ids)), 3)
            self.assertEqual(ids, [_expected_id(FILE_A, n) for n in (1, 2, 3)])

    def test_quoted_newline_is_one_record(self):
        path = self._csv("multiline.csv", 'a,b\n"line1\nline2",1\nplain,2\n"x\r\ny",3\n')
        for ingest in self._each_copy():
            rows = self._rows(ingest, path, FILE_A)
            self.assertEqual(len(rows), 3)
            self.assertIn("\n", rows[0]["a"])
            self.assertEqual([r["b"] for r in rows], ["1", "2", "3"])
            self.assertEqual([r[RECORD_ID] for r in rows], [_expected_id(FILE_A, n) for n in (1, 2, 3)])

    def test_same_csv_with_other_file_id_gives_disjoint_ids(self):
        path = self._csv("two_files.csv", "a,b\nx,1\ny,2\n")
        for ingest in self._each_copy():
            ids_a = {r[RECORD_ID] for r in self._rows(ingest, path, FILE_A)}
            ids_b = {r[RECORD_ID] for r in self._rows(ingest, path, FILE_B)}
            self.assertEqual(len(ids_a), 2)
            self.assertEqual(len(ids_b), 2)
            self.assertFalse(ids_a & ids_b)

    def test_large_file_is_stable_and_unique(self):
        body = "".join(f"v{n},{n}\n" for n in range(1, 3001))
        path = self._csv("large.csv", "a,b\n" + body)
        for ingest in self._each_copy():
            first = self._rows(ingest, path, FILE_A)
            second = self._rows(ingest, path, FILE_A)
            self.assertEqual([r["a"] for r in first], [f"v{n}" for n in range(1, 3001)])
            self.assertEqual([r[RECORD_ID] for r in first], [r[RECORD_ID] for r in second])
            self.assertEqual(len({r[RECORD_ID] for r in first}), 3000)
            self.assertEqual(first[1499][RECORD_ID], _expected_id(FILE_A, 1500))

    def test_source_columns_named_like_system_columns_are_preserved(self):
        path = self._csv("clash.csv", f"a,{RECORD_ID}\nx,orig1\ny,orig2\n")
        for ingest in self._each_copy():
            rows = self._rows(ingest, path, FILE_A)
            self.assertEqual([r["__raw___maps_meta_record_id"] for r in rows], ["orig1", "orig2"])
            self.assertEqual([r[RECORD_ID] for r in rows], [_expected_id(FILE_A, 1), _expected_id(FILE_A, 2)])

    def test_reserved_temp_column_in_source_is_rejected(self):
        path = self._csv("tmpclash.csv", "a,__maps_tmp_record_id\nx,1\n")
        for ingest in self._each_copy():
            df, _ = ingest._load_csv(self.spark, path)
            with self.assertRaises(ValueError):
                ingest._assign_record_ids(df, FILE_A)

    def test_malformed_csv_still_fails_the_file(self):
        path = self._csv("bad.csv", 'a,b,c\n1,2,3\n4,5\n6,7,8,9\n"x,y,z\n')
        for ingest in self._each_copy():
            with self.assertRaises(ValueError):
                ingest._load_csv(self.spark, path)


@unittest.skipUnless(_HAS_PYSPARK, "pyspark가 필요하다")
class RecordIdPropagationTests(unittest.TestCase):
    """Bronze가 만든 ID가 DQ Candidate를 거쳐 매핑 입력 바인딩을 통과하는지 확인한다.

    Silver Load는 Candidate를 그대로 overwrite 복사한다(컬럼 선택·변경 없음). 로컬에는 Delta가 없어
    Silver 쓰기 자체는 여기서 실행하지 않고 그 입력인 Candidate DataFrame까지 확인한다.
    """

    @classmethod
    def setUpClass(cls):
        try:
            cls.spark = (
                SparkSession.builder.master("local[2]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .appName("record-id-propagation")
                .getOrCreate()
            )
        except Exception as exc:
            raise unittest.SkipTest(f"로컬 Spark를 시작할 수 없다: {exc}")
        cls.tmp = Path(tempfile.mkdtemp(prefix="record-id-prop-"))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def test_id_survives_dq_candidate_and_passes_mapping_binding(self):
        # schema_management/canonical_loading은 `common.config`를 최상위 패키지로 import한다.
        sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))
        from data_pipeline.dq import dq_runner
        from data_pipeline.mapping_run import mapping_errors, mapping_plan
        from data_pipeline.schema_management.schema_extractor import extract_schema
        from data_pipeline.canonical_loading.canonical_transformer import build_canonical_projection

        ingest = _load_ingest(BRONZE_NOTEBOOKS["deployed"])
        path = self.tmp / "p.csv"
        path.write_bytes("name,qty\nkim,1\nkim,1\nlee,2\n".encode("utf-8"))
        df, _ = ingest._load_csv(self.spark, str(path))
        df = ingest._assign_record_ids(df, FILE_A)
        bronze = ingest._add_lineage_columns(df, {
            "file_id": FILE_A, "source_file_name": "p.csv", "customer_name": "cust",
            "customer_id": CUSTOMER_ID, "ingest_date": "2026-11-19", "batch_id": BATCH_ID,
        })
        bronze_ids = [r[RECORD_ID] for r in bronze.collect()]

        # 스키마·정규화 입력에는 시스템 컬럼이 들어가지 않는다(스키마 해시 입력에서도 제외).
        schema = extract_schema(bronze)
        self.assertEqual([c["column_name"] for c in schema], ["name", "qty"])
        projection = build_canonical_projection(bronze.columns, schema)
        self.assertEqual([name for name, _ in projection], ["name", "qty"])

        candidate, counts, _summaries, _semantic = dq_runner.prepare_candidate_rows(
            bronze, BATCH_ID, FILE_A, schema, [], "99999999-2222-3333-4444-555555555555")
        self.assertEqual(counts["candidate_row_count"], 3)
        self.assertIn(RECORD_ID, candidate.columns)
        candidate_ids = sorted(r[RECORD_ID] for r in candidate.collect())
        self.assertEqual(candidate_ids, sorted(bronze_ids))

        # 매핑 엔진 입력 바인딩: SOURCE_RECORD_ID_MISSING 없이 업무 컬럼만 묶는다.
        package = {"mapping_plan": {"source_to_target": [{"source_column": "name"}, {"source_column": "qty"}]}}
        bound = mapping_plan.bind_source_columns(package, list(candidate.columns))
        self.assertEqual(bound, {"name": "name", "qty": "qty"})

        # ID가 없는 입력(기존 데이터)은 임의 생성 없이 거부된다.
        legacy = [c for c in candidate.columns if c != RECORD_ID]
        with self.assertRaises(mapping_errors.PlanError) as ctx:
            mapping_plan.bind_source_columns(package, legacy)
        self.assertTrue(any(
            problem.get("code") == mapping_errors.SOURCE_RECORD_ID_MISSING
            for problem in getattr(ctx.exception, "diagnostics", [])
        ) or mapping_errors.SOURCE_RECORD_ID_MISSING in str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
