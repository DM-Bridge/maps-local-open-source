"""Bronze Load의 CSV·TXT·XLSX·JSON 다중 형식 지원 검증.

XLSX·JSON 파서는 Spark 없이 순수 파이썬으로 검증하고, DataFrame 계약(업무 컬럼 문자열, record_id,
스키마 해시, 혼합 배치)은 로컬 Spark(Java 17 + pyspark)로 검증한다. Delta 쓰기는 로컬에 없으므로
writer를 대체해 저장 직전 DataFrame과 테이블명을 확인한다. XLSX 테스트는 openpyxl이 필요하다.
"""

import datetime
import importlib
import json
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
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

try:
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

try:
    import openpyxl
    _HAS_OPENPYXL = True
except ImportError:
    _HAS_OPENPYXL = False

BUILTINS = {
    "deployed": ROOT / "fabric/Data_Pipeline_Validation/001_bronze_load.Notebook/Resources/builtin",
    "dev": ROOT / "fabric/Development_bolyun/00_bronze_load Copy_blk.Notebook/Resources/builtin",
}
FILE_A = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
FILE_B = "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
FILE_C = "cccccccc-bbbb-cccc-dddd-eeeeeeeeeeee"
FILE_D = "dddddddd-bbbb-cccc-dddd-eeeeeeeeeeee"
BATCH_ID = "11111111-2222-3333-4444-555555555555"
CUSTOMER_ID = "cccccccc-bbbb-cccc-dddd-eeeeeeeeeeee"
RECORD_ID = "__maps_meta_record_id"
TMP_ID = "__maps_tmp_record_id"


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


def _json_bytes(text):
    return text.encode("utf-8")


# ---------------------------------------------------------------------------
# XLSX 파서(Spark 불필요)
# ---------------------------------------------------------------------------
def _xlsx_bytes(rows, sheets=None, number_formats=None):
    """rows를 첫 시트에 쓴 XLSX 바이트를 만든다. number_formats={'A2': '00000'}."""
    import io

    workbook = openpyxl.Workbook()
    sheet = workbook.active
    for row in rows:
        sheet.append(row)
    for coordinate, number_format in (number_formats or {}).items():
        sheet[coordinate].number_format = number_format
    for title in sheets or []:
        workbook.create_sheet(title)
    buffer = io.BytesIO()
    workbook.save(buffer)
    return buffer.getvalue()


@unittest.skipUnless(_HAS_OPENPYXL, "openpyxl이 필요하다")
class XlsxParserTests(unittest.TestCase):
    def setUp(self):
        self.ingest = _load_ingest(BUILTINS["deployed"])

    def test_values_follow_documented_string_policy(self):
        content = _xlsx_bytes(
            [
                ["code", "num", "formatted", "flt", "whole", "flag", "day", "stamp", "clock", "empty"],
                [
                    "00123", 7, 123, 1.5, 2.0, True,
                    datetime.datetime(2026, 11, 25), datetime.datetime(2026, 11, 25, 13, 5, 9),
                    datetime.time(13, 5), None,
                ],
            ],
            number_formats={"C2": "00000"},
        )
        columns, rows = self.ingest._parse_xlsx(content)
        self.assertEqual(columns[:3], ["code", "num", "formatted"])
        self.assertEqual(
            rows[0],
            ("00123", "7", "123", "1.5", "2", "true", "2026-11-25", "2026-11-25 13:05:09", "13:05:00", None),
        )

    def test_text_leading_zero_and_formatted_number_differ(self):
        content = _xlsx_bytes([["v"], ["00123"], [123]], number_formats={"A3": "00000"})
        _columns, rows = self.ingest._parse_xlsx(content)
        self.assertEqual([r[0] for r in rows], ["00123", "123"])

    def test_empty_cells_are_null_and_blank_rows_are_skipped(self):
        content = _xlsx_bytes([["a", "b"], ["x", None], [None, None], ["y", "z"]])
        columns, rows = self.ingest._parse_xlsx(content)
        self.assertEqual(columns, ["a", "b"])
        self.assertEqual(rows, [("x", None), ("y", "z")])

    def test_header_whitespace_is_preserved_like_csv(self):
        content = _xlsx_bytes([[" a ", "b"], ["1", "2"]])
        columns, _rows = self.ingest._parse_xlsx(content)
        self.assertEqual(columns, [" a ", "b"])

    def _rejects(self, content, fragment=None):
        with self.assertRaises(ValueError) as caught:
            self.ingest._parse_xlsx(content)
        if fragment:
            self.assertIn(fragment, str(caught.exception))

    def test_multiple_sheets_are_rejected(self):
        self._rejects(_xlsx_bytes([["a"], ["1"]], sheets=["extra"]), "시트가 정확히 1개")

    def test_chart_sheet_is_rejected(self):
        import io

        workbook = openpyxl.Workbook()
        workbook.remove(workbook.active)
        workbook.create_chartsheet("chart")
        buffer = io.BytesIO()
        workbook.save(buffer)
        self._rejects(buffer.getvalue())

    def test_formula_cell_is_rejected_but_empty_cell_is_not(self):
        self._rejects(_xlsx_bytes([["a", "b"], ["=1+1", "x"]]), "수식")
        self._rejects(_xlsx_bytes([["a", "b"], [1, "=SUM(A2:A2)"]]), "수식")
        columns, rows = self.ingest._parse_xlsx(_xlsx_bytes([["a", "b"], [1, None]]))
        self.assertEqual(rows, [("1", None)])

    def test_error_cell_is_rejected(self):
        self._rejects(_xlsx_bytes([["a"], ["#N/A"]]), "오류 셀")

    def test_blank_duplicate_or_non_text_header_is_rejected(self):
        self._rejects(_xlsx_bytes([["a", None, "c"], ["1", "2", "3"]]), "헤더")
        self._rejects(_xlsx_bytes([["a", "A"], ["1", "2"]]), "중복")
        self._rejects(_xlsx_bytes([["a", 5], ["1", "2"]]), "텍스트가 아닙니다")
        self._rejects(_xlsx_bytes([[None, None], ["1", "2"]]), "첫 행")

    def test_value_outside_header_width_is_rejected(self):
        self._rejects(_xlsx_bytes([["a"], ["1", "stray"]]), "헤더가 없는 열")

    def test_no_data_rows_or_empty_sheet_is_rejected(self):
        with self.assertRaises(ValueError):
            columns, rows = self.ingest._parse_xlsx(_xlsx_bytes([["a", "b"]]))
            self.ingest._frame_from_records(None, columns, rows, FILE_A, "XLSX")
        self._rejects(_xlsx_bytes([]))

    def test_non_xlsx_bytes_are_rejected(self):
        self._rejects(b"not a zip", "XLSX")

    def test_row_and_cell_limits_apply_while_reading(self):
        content = _xlsx_bytes([["a", "b"], ["1", "1"], ["2", "2"], ["3", "3"]])
        with mock.patch.object(self.ingest, "XLSX_MAX_ROWS", 2):
            self._rejects(content, "한도")
        with mock.patch.object(self.ingest, "XLSX_MAX_CELLS", 5):
            self._rejects(content, "한도")

    def test_uncompressed_size_limit(self):
        content = _xlsx_bytes([["a"], ["1"]])
        with mock.patch.object(self.ingest, "XLSX_MAX_UNCOMPRESSED_BYTES", 10):
            self._rejects(content, "압축 해제")


# ---------------------------------------------------------------------------
# JSON 파서(Spark 불필요)
# ---------------------------------------------------------------------------
class JsonParserTests(unittest.TestCase):
    def setUp(self):
        self.ingest = _load_ingest(BUILTINS["deployed"])

    def parse(self, text):
        return self.ingest._parse_json(_json_bytes(text))

    def _rejects(self, text, fragment=None):
        with self.assertRaises(ValueError) as caught:
            self.parse(text)
        if fragment:
            self.assertIn(fragment, str(caught.exception))

    def test_columns_follow_first_seen_order_and_missing_keys_are_null(self):
        columns, rows = self.parse('[{"b": "1", "a": "2"}, {"c": "3", "a": "4"}]')
        self.assertEqual(columns, ["b", "a", "c"])
        self.assertEqual(rows, [("1", "2", None), (None, "4", "3")])

    def test_null_empty_string_and_boolean_policy(self):
        _columns, rows = self.parse('[{"n": null, "e": "", "t": true, "f": false, "s": " x "}]')
        self.assertEqual(rows, [(None, "", "true", "false", " x ")])

    def test_number_tokens_keep_their_original_text(self):
        _columns, rows = self.parse(
            '[{"a": 1.0, "b": 1e3, "c": -0, "d": 12345678901234567890, "e": 0.10, "f": "007"}]'
        )
        self.assertEqual(rows, [("1.0", "1e3", "-0", "12345678901234567890", "0.10", "007")])

    def test_utf8_bom_is_accepted(self):
        columns, _rows = self.ingest._parse_json(b"\xef\xbb\xbf" + _json_bytes('[{"a": "한글"}]'))
        self.assertEqual(columns, ["a"])

    def test_unsupported_inputs_are_rejected(self):
        self._rejects('[{"a": 1, "a": 2}]', "중복 키")
        self._rejects('[{"a": {"x": 1}}]', "중첩")
        self._rejects('[{"a": [1, 2]}]', "중첩")
        self._rejects("[]", "빈")
        self._rejects('[{"a": NaN}]', "NaN")
        self._rejects('[{"a": Infinity}]', "Infinity")
        self._rejects('[{"a": -Infinity}]', "Infinity")
        self._rejects('{"a": 1}', "객체 배열")
        self._rejects('[1, 2]', "객체가 아닙니다")
        self._rejects('[{"a": 1}, [2]]', "객체가 아닙니다")
        self._rejects('[{"a": 1},', "형식 오류")
        self._rejects('{"a": 1}\n{"a": 2}', "형식 오류")  # JSON Lines는 지원하지 않는다
        self._rejects('[{"a": 1, "A": 2}]', "대소문자")
        self._rejects('[{"": 1}]', "비어")
        self._rejects("[{}]", "키가 없습니다")
        self._rejects('[{"a": "\\ud800"}]', "유니코드")

    def test_non_utf8_is_rejected(self):
        with self.assertRaises(ValueError):
            self.ingest._parse_json("[{\"a\": \"한\"}]".encode("cp949"))

    def test_record_and_cell_limits(self):
        with mock.patch.object(self.ingest, "JSON_MAX_RECORDS", 1):
            self._rejects('[{"a": 1}, {"a": 2}]', "한도")
        with mock.patch.object(self.ingest, "JSON_MAX_CELLS", 3):
            self._rejects('[{"a": 1, "b": 2}, {"a": 3, "b": 4}]', "한도")


class ExtensionAndListingTests(unittest.TestCase):
    def setUp(self):
        self.ingest = _load_ingest(BUILTINS["deployed"])

    def _ls(self, names):
        entries = [
            types.SimpleNamespace(name=n, path=f"Files/landing/{n}", isDir=False, size=10) for n in names
        ]
        return types.SimpleNamespace(fs=types.SimpleNamespace(ls=lambda _p: entries))

    def test_supported_extensions_are_case_insensitive_and_sorted(self):
        files = self.ingest._list_landing_files(self._ls(["b.XLSX", "a.CSV", "c.Json", "d.txt"]), "p")
        self.assertEqual([f[0] for f in files], ["a.CSV", "b.XLSX", "c.Json", "d.txt"])
        self.assertEqual(files[0][2], 10)

    def test_other_formats_are_rejected(self):
        for name in ("a.zip", "a.xls", "a.jsonl", "a.tsv", "a"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.ingest._list_landing_files(self._ls(["ok.csv", name]), "p")

    def test_size_is_checked_before_reading(self):
        spark = mock.Mock()  # 읽기 시도가 있으면 실패하지 않으므로 호출 여부로 확인한다
        with self.assertRaises(ValueError):
            self.ingest._load_file(
                spark, "big.xlsx", "Files/big.xlsx", self.ingest.XLSX_MAX_FILE_BYTES + 1, FILE_A
            )
        with self.assertRaises(ValueError):
            self.ingest._load_file(
                spark, "big.json", "Files/big.json", self.ingest.JSON_MAX_FILE_BYTES + 1, FILE_A
            )
        spark.read.format.assert_not_called()


# ---------------------------------------------------------------------------
# Spark: DataFrame 계약, record_id, 스키마 해시, 혼합 배치
# ---------------------------------------------------------------------------
class _FakeWriter:
    def __init__(self, sink, df, real_writer):
        self.sink, self.df, self._real_writer = sink, df, real_writer

    def format(self, name):
        if name == "noop":  # 파싱 검증용 noop 쓰기는 실제 writer로 실행한다
            return self._real_writer.format(name)
        return self

    def mode(self, _):
        return self

    def option(self, *_):
        return self

    def saveAsTable(self, name):
        self.sink.append((name, self.df))


class _SparkProxy:
    """로컬 Spark를 감싸 Delta 정리 단계(catalog)만 대체한다."""

    def __init__(self, spark):
        self._spark = spark
        self.catalog = types.SimpleNamespace(listTables=lambda *_: [])

    def __getattr__(self, name):
        return getattr(self._spark, name)


@unittest.skipUnless(_HAS_PYSPARK, "pyspark가 필요하다")
class SparkContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            cls.spark = (
                SparkSession.builder.master("local[2]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .appName("bronze-multiformat")
                .getOrCreate()
            )
        except Exception as exc:
            raise unittest.SkipTest(f"로컬 Spark를 시작할 수 없다: {exc}")
        cls.tmp = Path(tempfile.mkdtemp(prefix="bronze-multi-"))

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.tmp, ignore_errors=True)

    # -- fixtures ---------------------------------------------------------
    def _write(self, name, content):
        path = self.tmp / name
        path.write_bytes(content if isinstance(content, bytes) else content.encode("utf-8"))
        return str(path)

    def _logical_files(self, stem):
        """같은 논리 데이터(중복 행, 선행 0, null, 빈 문자열 포함)를 네 형식으로 만든다."""
        header = ["code", "name", "note"]
        data = [
            ["00123", "kim", "x"],
            ["00123", "kim", "x"],  # 중복 행
            ["7", "lee", None],  # null
            ["8", "park", "y"],
        ]
        csv_lines = [",".join(header)]
        txt_lines = ["\t".join(header)]
        for code, name, note in data:
            csv_lines.append(f"{code},{name},{'' if note is None else note}")
            txt_lines.append(f"{code}\t{name}\t{'' if note is None else note}")
        paths = {
            "csv": self._write(f"{stem}.csv", "\n".join(csv_lines) + "\n"),
            "txt": self._write(f"{stem}.txt", "\n".join(txt_lines) + "\n"),
            "json": self._write(
                f"{stem}.json",
                json.dumps([dict(zip(header, row)) for row in data], ensure_ascii=False),
            ),
        }
        if _HAS_OPENPYXL:
            paths["xlsx"] = self._write(f"{stem}.xlsx", _xlsx_bytes([header] + data))
        return paths

    def _frame(self, ingest, path, file_id):
        df, count = ingest._load_file(self.spark, Path(path).name, path, Path(path).stat().st_size, file_id)
        return df, count

    def _bronze(self, ingest, path, file_id):
        df, count = self._frame(ingest, path, file_id)
        return ingest._add_lineage_columns(df, {
            "file_id": file_id, "source_file_name": Path(path).name, "customer_name": "cust",
            "customer_id": CUSTOMER_ID, "ingest_date": "2026-11-25", "batch_id": BATCH_ID,
        }), count

    # -- tests ------------------------------------------------------------
    def test_every_format_returns_string_business_columns_and_hidden_temp_id(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        for fmt, path in self._logical_files("shape").items():
            with self.subTest(fmt=fmt):
                df, count = self._frame(ingest, path, FILE_A)
                self.assertEqual(count, 4)
                self.assertEqual(df.columns, ["code", "name", "note", TMP_ID])
                self.assertTrue(all(f.dataType.simpleString() == "string" for f in df.schema.fields))
                bronze, _ = self._bronze(ingest, path, FILE_A)
                self.assertEqual(
                    bronze.columns,
                    ["code", "name", "note", RECORD_ID, "__maps_meta_file_id", "__maps_meta_source_file_name",
                     "__maps_meta_customer_name", "__maps_meta_customer_id", "__maps_meta_ingest_date",
                     "__maps_meta_batch_id"],
                )
                self.assertNotIn(TMP_ID, bronze.columns)

    def test_same_logical_data_gives_same_values_ids_and_schema_hash(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))
        try:
            for name in [n for n in sys.modules if n == "common" or n.startswith("common.")]:
                del sys.modules[name]
            from schema_management.schema_extractor import extract_schema
            from schema_management.schema_hasher import generate_schema_hash
        finally:
            sys.path.remove(str(ROOT / "src" / "data_pipeline"))

        results = {}
        for fmt, path in self._logical_files("same").items():
            bronze, _ = self._bronze(ingest, path, FILE_A)
            rows = [r.asDict() for r in bronze.collect()]
            results[fmt] = (
                [(r["code"], r["name"], r["note"], r[RECORD_ID]) for r in rows],
                generate_schema_hash(extract_schema(bronze)),
            )
        expected_rows = [
            ("00123", "kim", "x", _expected_id(FILE_A, 1)),
            ("00123", "kim", "x", _expected_id(FILE_A, 2)),
            ("7", "lee", None, _expected_id(FILE_A, 3)),
            ("8", "park", "y", _expected_id(FILE_A, 4)),
        ]
        reference_hash = results["csv"][1]
        for fmt, (rows, schema_hash) in results.items():
            with self.subTest(fmt=fmt):
                self.assertEqual(rows, expected_rows)
                self.assertEqual(schema_hash, reference_hash)

    def test_record_ids_are_stable_on_rerun_and_distinct_for_duplicate_rows(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        for fmt, path in self._logical_files("stable").items():
            with self.subTest(fmt=fmt):
                first = [r[RECORD_ID] for r in self._bronze(ingest, path, FILE_A)[0].collect()]
                second = [r[RECORD_ID] for r in self._bronze(ingest, path, FILE_A)[0].collect()]
                self.assertEqual(first, second)
                self.assertEqual(len(set(first)), 4)
                self.assertEqual(first, [_expected_id(FILE_A, n) for n in (1, 2, 3, 4)])
                other = [r[RECORD_ID] for r in self._bronze(ingest, path, FILE_B)[0].collect()]
                self.assertFalse(set(first) & set(other))

    @unittest.skipUnless(_HAS_OPENPYXL, "openpyxl이 필요하다")
    def test_xlsx_skipped_blank_rows_do_not_consume_ordinals(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        path = self._write("blank.xlsx", _xlsx_bytes([["a"], ["x"], [None], ["y"]]))
        ids = [r[RECORD_ID] for r in self._bronze(ingest, path, FILE_A)[0].collect()]
        self.assertEqual(ids, [_expected_id(FILE_A, 1), _expected_id(FILE_A, 2)])

    def test_source_columns_named_like_the_temp_id_are_rejected_for_every_format(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        paths = {
            "csv": self._write("tmp.csv", f"a,{TMP_ID}\nx,1\n"),
            "txt": self._write("tmp.txt", f"a\t{TMP_ID}\nx\t1\n"),
            "json": self._write("tmp.json", json.dumps([{"a": "x", TMP_ID: "1"}])),
        }
        if _HAS_OPENPYXL:
            paths["xlsx"] = self._write("tmp.xlsx", _xlsx_bytes([["a", TMP_ID], ["x", "1"]]))
        for fmt, path in paths.items():
            with self.subTest(fmt=fmt), self.assertRaises(ValueError):
                self._frame(ingest, path, FILE_A)

    def test_source_columns_named_like_system_columns_are_preserved_for_every_format(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        paths = {"json": self._write("sys.json", json.dumps([{"a": "x", RECORD_ID: "orig"}]))}
        if _HAS_OPENPYXL:
            paths["xlsx"] = self._write("sys.xlsx", _xlsx_bytes([["a", RECORD_ID], ["x", "orig"]]))
        for fmt, path in paths.items():
            with self.subTest(fmt=fmt):
                row = self._bronze(ingest, path, FILE_A)[0].collect()[0].asDict()
                self.assertEqual(row["__raw___maps_meta_record_id"], "orig")
                self.assertEqual(row[RECORD_ID], _expected_id(FILE_A, 1))

    def test_null_and_empty_string_policy(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        csv_df, _ = self._frame(ingest, self._write("nul.csv", "a,b\nx,\n"), FILE_A)
        txt_df, _ = self._frame(ingest, self._write("nul.txt", "a\tb\nx\t\n"), FILE_A)
        json_df, _ = self._frame(
            ingest,
            self._write("nul.json", json.dumps([{"a": "x", "b": ""}, {"a": "y", "b": None}, {"a": "z"}])),
            FILE_A,
        )
        # 따옴표 없는 빈 값은 CSV·TXT에서 null이고, JSON의 ""는 빈 문자열, null과 누락 키는 null이다.
        self.assertIsNone(csv_df.collect()[0]["b"])
        self.assertIsNone(txt_df.collect()[0]["b"])
        self.assertEqual([r["b"] for r in json_df.collect()], ["", None, None])

    def test_txt_reads_tab_delimited_utf8_with_header(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        path = self._write("tab.txt", "이름\t값\n김\t1\n이\t2\n")
        df, count = self._frame(ingest, path, FILE_A)
        self.assertEqual((count, df.columns[:2]), (2, ["이름", "값"]))

    def test_txt_single_column_file_is_accepted(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        path = self._write("single.txt", "only,comma|or;semicolon\nrow1\nrow2\n")
        df, count = self._frame(ingest, path, FILE_A)
        self.assertEqual(count, 2)
        self.assertEqual(df.columns, ["only,comma|or;semicolon", TMP_ID])

    def test_txt_known_limitation_comma_file_reads_as_single_column(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        path = self._write("comma.txt", "a,b,c\n1,2,3\n")
        df, _count = self._frame(ingest, path, FILE_A)
        self.assertEqual(df.columns, ["a,b,c", TMP_ID])  # 문서화한 한계: 반려되지 않는다

    def test_txt_malformed_or_empty_is_rejected(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        for name, text in (
            ("ragged.txt", "a\tb\tc\n1\t2\n3\t4\t5\t6\n"),
            ("empty.txt", "a\tb\n"),
        ):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self._frame(ingest, self._write(name, text), FILE_A)

    def _quoted_rows(self, ingest, ext, sep, body):
        path = self._write(f"quotes.{ext}", sep.join(["a", "b"]) + "\n" + body)
        df, _count = self._frame(ingest, path, FILE_A)
        return [(r["a"], r["b"]) for r in df.collect()]

    def test_doubled_quotes_are_read_as_one_quote(self):
        # RFC 4180(Excel 저장 방식): 따옴표로 감싼 값 안의 ""는 따옴표 한 개다.
        for label, builtin in BUILTINS.items():
            ingest = _load_ingest(builtin)
            for ext, sep in (("csv", ","), ("txt", "\t")):
                for case, quoted, expected in (
                    ("plain", '"say ""hi"""', 'say "hi"'),
                    ("delimiter", f'"say ""hi{sep} there"""', f'say "hi{sep} there"'),
                    ("newline", '"l1 ""q""\nl2"', 'l1 "q"\nl2'),
                    ("only a quote", '""""', '"'),
                    ("json text", '"{""k"": ""v""}"', '{"k": "v"}'),
                ):
                    with self.subTest(notebook=label, ext=ext, case=case):
                        rows = self._quoted_rows(ingest, ext, sep, f"{quoted}{sep}2\n")
                        self.assertEqual(rows, [(expected, "2")])

    def test_doubled_quotes_in_header_are_read_as_one_quote(self):
        for ext, sep in (("csv", ","), ("txt", "\t")):
            with self.subTest(ext=ext):
                ingest = _load_ingest(BUILTINS["deployed"])
                path = self._write(f"quoted_header.{ext}", f'"a ""x"""{sep}b\n1{sep}2\n')
                df, _count = self._frame(ingest, path, FILE_A)
                self.assertEqual(df.columns, ['a "x"', "b", TMP_ID])

    def test_backslash_is_an_ordinary_character(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        for ext, sep in (("csv", ","), ("txt", "\t")):
            for case, field, expected in (
                ("trailing in quoted", '"C:\\dir\\"', "C:\\dir\\"),
                ("double in quoted", '"a\\\\b"', "a\\\\b"),
                ("unquoted", "C:\\dir\\", "C:\\dir\\"),
            ):
                with self.subTest(ext=ext, case=case):
                    rows = self._quoted_rows(ingest, ext, sep, f"{field}{sep}2\n")
                    self.assertEqual(rows, [(expected, "2")])

    def test_quotes_inside_unquoted_values_and_empty_quoted_values_are_unchanged(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        rows = self._quoted_rows(ingest, "csv", ",", '5" pipe,say "hi"\na""b,""\n')
        self.assertEqual(rows, [('5" pipe', 'say "hi"'), ('a""b', None)])

    def test_csv_path_matches_legacy_reader_and_assignment(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        path = self._write("legacy.csv", 'a,b\n"l1\nl2",1\nplain,2\n')
        legacy_df, legacy_count = ingest._load_csv(self.spark, path)
        legacy_df = ingest._assign_record_ids(legacy_df, FILE_A)
        new_df, new_count = self._frame(ingest, path, FILE_A)
        self.assertEqual(legacy_count, new_count)
        self.assertEqual(legacy_df.schema, new_df.schema)
        self.assertEqual([tuple(r) for r in legacy_df.collect()], [tuple(r) for r in new_df.collect()])

    def _run_batch(self, ingest, names, files, saved):
        spark = _SparkProxy(self.spark)
        entries = [
            types.SimpleNamespace(
                name=n, path=str(self.tmp / "batch" / n), isDir=False,
                size=(self.tmp / "batch" / n).stat().st_size,
            )
            for n in names
        ]
        notebookutils = types.SimpleNamespace(fs=types.SimpleNamespace(ls=lambda _p: entries))
        dataframe_class = type(self.spark.range(1))  # pyspark 4는 classic DataFrame이 write를 정의한다

        # DataFrame.write를 대체해 Delta 쓰기 대신 저장 직전 DataFrame과 테이블명을 기록한다.
        with mock.patch.object(ingest, "_bronze_table_identifier", side_effect=lambda t: t),                 mock.patch.object(dataframe_class, "write", _WriteDescriptor(saved, dataframe_class.write)):
            return ingest.ingest_batch_files(
                spark, notebookutils, "cust", CUSTOMER_ID, "2026-11-25", BATCH_ID, "run-1",
                json.dumps([{"file_id": files[n], "file_name": n} for n in names]),
            )

    def _batch_dir(self):
        batch = self.tmp / "batch"
        if batch.exists():
            shutil.rmtree(batch)
        batch.mkdir()
        return batch

    @unittest.skipUnless(_HAS_OPENPYXL, "openpyxl이 필요하다")
    def test_mixed_batch_creates_one_table_per_file_and_returns_file_ids(self):
        for label, builtin in BUILTINS.items():
            with self.subTest(notebook=label):
                ingest = _load_ingest(builtin)
                batch = self._batch_dir()
                logical = self._logical_files("mixed")
                files = {"a.csv": FILE_A, "b.xlsx": FILE_B, "c.json": FILE_C, "d.txt": FILE_D}
                for target, source in (("a.csv", "csv"), ("b.xlsx", "xlsx"), ("c.json", "json"), ("d.txt", "txt")):
                    shutil.copy(logical[source], batch / target)
                saved = []
                result = self._run_batch(ingest, sorted(files), files, saved)

                self.assertEqual([r["file_id"] for r in result], [FILE_A, FILE_B, FILE_C, FILE_D])
                self.assertEqual([r["file_name"] for r in result], sorted(files))
                self.assertEqual([r["rows"] for r in result], [4, 4, 4, 4])
                tables = [name for name, _df in saved]
                self.assertEqual(tables, [f"bronze_file_{i.replace('-', '')}" for i in (FILE_A, FILE_B, FILE_C, FILE_D)])
                for (name, df), (file_name, file_id) in zip(saved, sorted(files.items())):
                    rows = [r.asDict() for r in df.collect()]
                    self.assertEqual({r["__maps_meta_file_id"] for r in rows}, {file_id})
                    self.assertEqual({r["__maps_meta_source_file_name"] for r in rows}, {file_name})
                    self.assertEqual([r[RECORD_ID] for r in rows], [_expected_id(file_id, n) for n in (1, 2, 3, 4)])
                    self.assertEqual(df.columns[:3], ["code", "name", "note"])

                # 같은 file_id로 재시도하면 같은 테이블·같은 record_id가 나온다.
                again = []
                self._run_batch(ingest, sorted(files), files, again)
                self.assertEqual([n for n, _ in again], tables)
                self.assertEqual(
                    [[r[RECORD_ID] for r in df.collect()] for _n, df in saved],
                    [[r[RECORD_ID] for r in df.collect()] for _n, df in again],
                )

    @unittest.skipUnless(_HAS_OPENPYXL, "openpyxl이 필요하다")
    def test_rejected_files_stop_the_batch_before_any_table_write(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        batch = self._batch_dir()
        (batch / "good.csv").write_bytes(b"a,b\n1,2\n")
        (batch / "multi.xlsx").write_bytes(_xlsx_bytes([["a"], ["1"]], sheets=["second"]))
        (batch / "nested.json").write_bytes(b'[{"a": {"x": 1}}]')
        (batch / "ragged.txt").write_bytes(b"a\tb\n1\n2\t3\t4\n")
        files = {
            "good.csv": FILE_A, "multi.xlsx": FILE_B, "nested.json": FILE_C, "ragged.txt": FILE_D,
        }
        saved = []
        with self.assertRaises(ValueError) as caught:
            self._run_batch(ingest, sorted(files), files, saved)
        message = str(caught.exception)
        for rejected in ("multi.xlsx", "nested.json", "ragged.txt"):
            self.assertIn(rejected, message)
        self.assertNotIn("good.csv:", message)
        self.assertEqual(saved, [])  # 어떤 Bronze 테이블도 쓰지 않았다


class _WriteDescriptor:
    """DataFrame.write를 대체해 saveAsTable 호출 시 (테이블명, DataFrame)을 기록한다."""

    def __init__(self, sink, original):
        self.sink, self.original = sink, original

    def __get__(self, df, _owner=None):
        return _FakeWriter(self.sink, df, self.original.fget(df))


if __name__ == "__main__":
    unittest.main()
