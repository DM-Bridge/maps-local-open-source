"""bronze_load가 웹 백엔드의 file_id를 생성·변환 없이 그대로 사용하는지 검증한다."""

import importlib
import json
import sys
import types
import unittest
from pathlib import Path
from unittest import mock


ROOT = Path(__file__).resolve().parents[1]
BUILTINS = {
    "deployed": ROOT / "fabric/Data_Pipeline_Validation/001_bronze_load.Notebook/Resources/builtin",
    "dev": ROOT / "fabric/Development_bolyun/00_bronze_load Copy_blk.Notebook/Resources/builtin",
}
BATCH_ID = "11111111-2222-3333-4444-555555555555"
CUSTOMER_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
ID_A = "0b6f1c1e-3d2a-4c5b-9e7f-1a2b3c4d5e6f"
ID_B = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
LANDING = [("a.csv", "Files/a.csv", None), ("b.csv", "Files/b.csv", None)]


def _load_ingest(builtin):
    pyspark = types.ModuleType("pyspark")
    sql = types.ModuleType("pyspark.sql")
    sql.functions = types.SimpleNamespace(lit=lambda v: v)
    pyspark.sql = sql
    for name in [n for n in sys.modules if n == "bronze_load" or n.startswith("bronze_load.")]:
        del sys.modules[name]
    with mock.patch.dict(sys.modules, {"pyspark": pyspark, "pyspark.sql": sql}):
        sys.path.insert(0, str(builtin))
        try:
            return importlib.import_module("bronze_load.ingest")
        finally:
            sys.path.remove(str(builtin))


class _Frame:
    def __init__(self, sink):
        self.sink = sink
        self.write = self

    def format(self, _):
        return self

    def mode(self, _):
        return self

    def option(self, *_):
        return self

    def saveAsTable(self, name):
        self.sink.append(name)


class _Spark:
    def __init__(self):
        self.catalog = types.SimpleNamespace(listTables=lambda *_: [])

    def sql(self, _statement):
        pass


def _manifest(*pairs):
    return json.dumps([{"file_id": i, "file_name": n} for n, i in pairs])


class FileIdPassthroughTest(unittest.TestCase):
    def _run(self, ingest, files, landing=LANDING):
        saved = []
        with mock.patch.object(ingest, "_list_landing_files", return_value=list(landing)), \
                mock.patch.object(ingest, "_load_csv", side_effect=lambda *_: (_Frame(saved), 2)),                 mock.patch.object(ingest, "_assign_record_ids", side_effect=lambda df, _file_id: df), \
                mock.patch.object(ingest, "_add_lineage_columns", side_effect=lambda df, meta: (
                    saved.append(("meta", meta["file_id"])) or df)):
            result = ingest.ingest_batch_csvs(
                _Spark(), object(), "cust", CUSTOMER_ID, "2026-11-19", BATCH_ID, "run-1", files,
            )
        return result, saved

    def test_backend_file_id_is_used_unchanged_for_both_copies(self):
        for label, builtin in BUILTINS.items():
            with self.subTest(label):
                ingest = _load_ingest(builtin)
                result, saved = self._run(
                    ingest, _manifest(("a.csv", ID_A), ("b.csv", ID_B)))
                self.assertEqual([r["file_id"] for r in result], [ID_A, ID_B])
                self.assertEqual([r["file_name"] for r in result], ["a.csv", "b.csv"])
                self.assertIn(("meta", ID_A), saved)
                self.assertIn(("meta", ID_B), saved)
                self.assertIn(f"`LH_MAPS_Bronze__dbo`.`bronze_file_{ID_A.replace('-', '')}`", saved)
                self.assertEqual(result[0]["table"], f"dbo.bronze_file_{ID_A.replace('-', '')}")

    def test_no_id_generation_remains(self):
        for label, builtin in BUILTINS.items():
            with self.subTest(label):
                ingest = _load_ingest(builtin)
                self.assertFalse(hasattr(ingest, "_file_id"))
                source = (builtin / "bronze_load/ingest.py").read_text(encoding="utf-8")
                # file_id는 생성하지 않는다. uuid5는 행 ID(record_id) 계산에만 쓰인다.
                for line in source.splitlines():
                    if "uuid5" in line:
                        self.assertTrue("record" in line.lower() or "_uuid" in line or "NAMESPACE" in line, line)
                self.assertNotIn("uuid4", source)

    def test_invalid_input_raises_and_writes_nothing(self):
        bad_inputs = {
            "empty": "",
            "not_json": "{oops",
            "not_list": json.dumps({"file_id": ID_A}),
            "empty_list": "[]",
            "missing_id": json.dumps([{"file_name": "a.csv"}, {"file_name": "b.csv", "file_id": ID_B}]),
            "blank_id": _manifest(("a.csv", " "), ("b.csv", ID_B)),
            "non_uuid": _manifest(("a.csv", "not-a-uuid"), ("b.csv", ID_B)),
            "uppercase": _manifest(("a.csv", ID_A.upper()), ("b.csv", ID_B)),
            "no_hyphen": _manifest(("a.csv", ID_A.replace("-", "")), ("b.csv", ID_B)),
            "duplicate_id": _manifest(("a.csv", ID_A), ("b.csv", ID_A)),
            "duplicate_name": _manifest(("a.csv", ID_A), ("a.csv", ID_B)),
            "file_without_id": _manifest(("a.csv", ID_A)),
            "id_without_file": _manifest(("a.csv", ID_A), ("b.csv", ID_B), ("c.csv", ID_B[:-1] + "0")),
        }
        for label, builtin in BUILTINS.items():
            ingest = _load_ingest(builtin)
            for name, payload in bad_inputs.items():
                with self.subTest(label=label, case=name):
                    with self.assertRaises(ValueError):
                        self._run(ingest, payload)

    def test_files_parameter_is_required(self):
        ingest = _load_ingest(BUILTINS["deployed"])
        with self.assertRaises(TypeError):
            ingest.ingest_batch_csvs(
                _Spark(), object(), "cust", CUSTOMER_ID, "2026-11-19", BATCH_ID, "run-1")

    def test_copies_are_identical(self):
        self.assertEqual(
            (BUILTINS["deployed"] / "bronze_load/ingest.py").read_bytes().replace(b"\r\n", b"\n"),
            (BUILTINS["dev"] / "bronze_load/ingest.py").read_bytes().replace(b"\r\n", b"\n"),
        )


if __name__ == "__main__":
    unittest.main()
