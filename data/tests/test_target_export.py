"""Target export of one Gold load run, on a local Spark.

REAL: the mapping run, the Gold load, the export's run selection, scope checks, row reconciliation,
Spark formatting and CSV writing. FAKE: Delta table storage (the in-memory store of
``test_mapping_gold_split``), the export result MERGE, and OneLake (a local temporary folder).
So Delta, ``notebookutils.fs`` copy/rename, OneLake and Fabric itself are NOT verified here.
"""
import csv
import hashlib
import importlib
import io
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from data_pipeline.target_export import csv_format
from data_pipeline.target_export import export_config as settings
from data_pipeline.target_export.export_store import NotebookFileStore

import test_mapping_gold_split as split

if split.SparkSession is not None:
    from pyspark.sql import functions as F
    from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, LongType, StringType,
                                   StructField, StructType, TimestampType, _make_type_verifier)

    # Notebooks import the packages from Built-in Resources as top-level ``mapping_run``; point those
    # names at the modules the harness patches while importing the export package.
    _ALIASES = ["mapping_run"]
    sys.modules["mapping_run"] = importlib.import_module("data_pipeline.mapping_run")
    for _path in sorted((ROOT / "src/data_pipeline/mapping_run").glob("[!_]*.py")):
        sys.modules[f"mapping_run.{_path.stem}"] = importlib.import_module(
            f"data_pipeline.mapping_run.{_path.stem}")
        _ALIASES.append(f"mapping_run.{_path.stem}")
    from data_pipeline.target_export import export_pipeline, export_repository
    for _name in _ALIASES:
        sys.modules.pop(_name, None)

    config, errors = split.config, split.errors

CUSTOMER_ID = "cust-1"
BATCH_ID = "batch-001"
ONELAKE = "mem://root"
PROJECT = f"customers/{CUSTOMER_ID}/projects/{BATCH_ID}"


class LocalOneLake:
    """The export's file store and package reader over a temporary folder."""

    def __init__(self, folder):
        self.folder = Path(folder)
        self.uploads = []
        self.fail_upload = set()  # final file names whose upload fails once
        self.truncate_on_move = set()

    def path(self, uri):
        assert uri.startswith(ONELAKE + "/"), uri
        return self.folder / uri[len(ONELAKE) + 1:]

    def put(self, key, text):
        path = self.folder / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(text.encode("utf-8"))

    def files(self, key):
        base = self.folder / key
        return sorted(p.relative_to(base).as_posix() for p in base.rglob("*") if p.is_file()) if base.exists() else []

    def read_text(self, uri):
        return self.path(uri).read_bytes().decode("utf-8")

    def directories(self, uri):
        path = self.path(uri)
        return sorted(p.name for p in path.iterdir() if p.is_dir()) if path.is_dir() else []

    def size(self, uri):
        path = self.path(uri)
        return path.stat().st_size if path.is_file() else None

    def upload(self, local_path, uri):
        name = uri.rsplit("/", 1)[1].rsplit(".", 1)[0]
        target = self.path(uri)
        target.parent.mkdir(parents=True, exist_ok=True)
        if name in self.fail_upload:
            self.fail_upload.discard(name)
            target.write_bytes(b"partial")
            raise OSError("injected upload failure with a value: secret-value")
        shutil.copyfile(local_path, target)
        self.uploads.append(name)

    def move(self, source, destination):
        target = self.path(destination)
        self.path(source).replace(target)
        if target.name in self.truncate_on_move:
            target.write_bytes(target.read_bytes()[:-1])

    def delete(self, uri):
        self.path(uri).unlink(missing_ok=True)


class CsvFormatTests(unittest.TestCase):
    def test_null_empty_quotes_newlines_and_spaces_stay_distinct(self):
        values = [None, "", "a,b", 'say "hi"', "line1\nline2", " padded ", "한글", "plain"]
        text = csv_format.record(values)
        self.assertEqual(text, ',"","a,b","say ""hi""","line1\nline2"," padded ",한글,plain\r\n')
        self.assertEqual(next(csv.reader(io.StringIO(text, newline=""))),
                         ["" if v is None else v for v in values])

    def test_numbers_and_booleans(self):
        self.assertEqual(csv_format.record([True, False, 0, -7, 10000000.0, 0.1, float("nan"), float("-inf")]),
                         "true,false,0,-7,10000000.0,0.1,NaN,-Infinity\r\n")
        with self.assertRaises(TypeError):
            csv_format.field(b"bytes")

    def test_file_is_utf8_without_bom_and_reports_rows_size_and_digest(self):
        with tempfile.TemporaryDirectory() as folder:
            path = str(Path(folder) / "T.csv")
            count, size, digest = csv_format.write_file(path, ["a", "b"], iter([("가", None), ("x", "")]))
            data = Path(path).read_bytes()
        self.assertEqual(data, 'a,b\r\n가,\r\nx,""\r\n'.encode("utf-8"))
        self.assertEqual((count, size, digest), (2, len(data), hashlib.sha256(data).hexdigest()))


class NotebookFileStoreTests(unittest.TestCase):
    def test_it_uses_the_notebookutils_file_calls(self):
        info = SimpleNamespace(name="T.csv", isDir=False, size=12)
        fs = mock.Mock()
        fs.exists.return_value = True
        fs.ls.return_value = [info, SimpleNamespace(name="v1/", isDir=True, size=0)]
        store = NotebookFileStore(fs)
        self.assertEqual(store.size("abfss://x/dir/T.csv"), 12)
        self.assertIsNone(store.size("abfss://x/dir/other.csv"))
        self.assertEqual(store.directories("abfss://x/dir"), ["v1"])
        store.move("abfss://x/a", "abfss://x/b")
        fs.mv.assert_called_once_with("abfss://x/a", "abfss://x/b", create_path=True, overwrite=True)
        store.upload(__file__, "abfss://x/c")
        self.assertTrue(fs.cp.call_args.args[0].startswith("file:///"))
        fs.exists.return_value = False
        self.assertEqual((store.size("abfss://x/dir/T.csv"), store.directories("abfss://x/dir")), (None, []))
        store.delete("abfss://x/c")
        fs.rm.assert_not_called()


@unittest.skipIf(split.SparkSession is None, "pyspark is not installed")
class ExportTestCase(split.SplitTestCase if split.SparkSession is not None else unittest.TestCase):
    def setUp(self):
        super().setUp()
        previous = self.spark.conf.get("spark.sql.session.timeZone")
        self.spark.conf.set("spark.sql.session.timeZone", "UTC")  # as in Fabric
        self.addCleanup(self.spark.conf.set, "spark.sql.session.timeZone", previous)
        # toLocalIterator opens the same flaky local socket as collect(); go through the retried one.
        frame_class = type(self.spark.range(0))
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.lake = LocalOneLake(folder.name)
        for owner, name, fake in ((frame_class, "toLocalIterator", lambda frame, *a: iter(frame.collect())),
                                  (export_repository, "save_rows", self.save_rows)):
            patcher = mock.patch.object(owner, name, fake)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.publish_package()

    def save_rows(self, spark, rows):
        verify = _make_type_verifier(export_repository.EXPORT_SCHEMA)
        for row in rows:
            verify(tuple(row[f.name] for f in export_repository.EXPORT_SCHEMA.fields))
            self.store.upsert(spark, row, export_repository.EXPORT_SCHEMA, settings.TARGET_EXPORT_TABLE,
                              list(export_repository.KEY_COLUMNS))

    def publish_package(self, customer=CUSTOMER_ID, batch=BATCH_ID):
        self.lake.put(settings.release_package_key(customer, batch, "release-001", self.sha), self.text)

    def loaded(self, rows=split.ROWS, key="key-1"):
        run_id = self.map_run(rows=rows, key=key)["mapping_run_id"]
        return self.load(run_id, key=key)["gold_load_run_id"]

    def export(self, gold_run_id, customer=CUSTOMER_ID, batch=BATCH_ID):
        pipeline = export_pipeline.TargetExportPipeline(self.store, store=self.lake, root=ONELAKE,
                                                        package_reader=self.lake)
        return pipeline.run(customer, batch, gold_run_id, pipeline_run_id="pl-export")

    def csv_bytes(self, gold_run_id, table):
        return (self.lake.folder / PROJECT / "exports" / gold_run_id / f"{table}.csv").read_bytes()

    def csv_rows(self, gold_run_id, table):
        text = self.csv_bytes(gold_run_id, table).decode("utf-8")
        return list(csv.reader(io.StringIO(text, newline="")))

    def recorded(self, gold_run_id):
        return {r["target_table"]: r for r in self.store.rows(settings.TARGET_EXPORT_TABLE)
                if r["gold_load_run_id"] == gold_run_id}

    @staticmethod
    def statuses(summary):
        return {t["target_table"]: t["status"] for t in summary["targets"]}

    def assert_rejected_export(self, code, *args, **kwargs):
        writes = list(self.store.writes)
        with self.assertRaises(export_pipeline.ExportError) as caught:
            self.export(*args, **kwargs)
        self.assertEqual(caught.exception.code, code)
        self.assertEqual(self.store.writes, writes)
        self.assertEqual(self.lake.uploads, [])


class MultipleTargetTests(ExportTestCase):
    def test_each_target_gets_one_csv_with_approved_columns_and_only_loaded_rows(self):
        gold_run = self.loaded()
        writes = len(self.store.writes)
        summary = self.export(gold_run)

        self.assertEqual(summary["status"], settings.RESULT_EXPORTED)
        self.assertEqual(self.lake.files(f"{PROJECT}/exports/{gold_run}"), ["customer.csv", "interaction.csv"])
        # Quarantined r3, r5, r6 (and interaction r2) are absent; WARNED r4 was loaded, so it is present.
        self.assertEqual(self.csv_bytes(gold_run, "customer"),
                         b"customer_id,customer_name\r\nc1,Al\r\nc2,Bo\r\nc4,Dorothy\r\n")
        self.assertEqual(self.csv_bytes(gold_run, "interaction"),
                         b"interaction_id,customer_id,event_at\r\n"
                         b"n1,c1,2026-01-01T00:00:00.000000Z\r\nn4,c4,2026-01-04T00:00:00.000000Z\r\n")
        # Only the export results are written: no Gold, candidate, lineage or Gold history write.
        self.assertEqual({table for _, table in self.store.writes[writes:]}, {settings.TARGET_EXPORT_TABLE})
        rows = self.recorded(gold_run)
        data = self.csv_bytes(gold_run, "customer")
        customer = rows["customer"]
        self.assertEqual(
            (customer["status"], customer["downloadable"], customer["row_count"], customer["file_size_bytes"],
             customer["file_sha256"], customer["object_key"], customer["file_uri"], customer["error_code"]),
            (settings.STATUS_AVAILABLE, True, 3, len(data), hashlib.sha256(data).hexdigest(),
             f"{PROJECT}/exports/{gold_run}/customer.csv",
             f"{ONELAKE}/{PROJECT}/exports/{gold_run}/customer.csv", None))
        self.assertEqual((customer["customer_id"], customer["batch_id"], customer["pipeline_run_id"]),
                         (CUSTOMER_ID, BATCH_ID, "pl-export"))
        self.assertEqual((summary["target_version"], customer["target_table_id"]), (None, None))
        export_pipeline.require_complete(summary)

    def test_target_id_and_version_come_from_the_delivered_target_model(self):
        document = {"customerId": CUSTOMER_ID, "batchId": BATCH_ID, "targetVersion": "t-0007",
                    "targetDecisionId": "tm-001", "targetFingerprint": "target-r3",
                    "mappingRevision": "mapping-r2",
                    "tables": [{"tableId": "TB-C", "tableName": "customer"},
                               {"tableId": "TB-I", "tableName": "interaction"}]}
        self.lake.put(f"{PROJECT}/target_model/t-0007/tm-001/mapping-mapping-r2.json", json.dumps(document))
        # A document of another decision fingerprint is ignored.
        self.lake.put(f"{PROJECT}/target_model/t-0006/tm-001/mapping-mapping-r2.json",
                      json.dumps(dict(document, targetVersion="t-0006", targetFingerprint="old")))
        gold_run = self.loaded()
        summary = self.export(gold_run)
        self.assertEqual(summary["target_version"], "t-0007")
        self.assertEqual({t["target_table"]: t["target_table_id"] for t in summary["targets"]},
                         {"customer": "TB-C", "interaction": "TB-I"})
        self.assertEqual({r["target_version"] for r in self.recorded(gold_run).values()}, {"t-0007"})

    def test_timestamps_are_written_in_utc_and_the_session_time_zone_is_restored(self):
        gold_run = self.loaded()
        self.spark.conf.set("spark.sql.session.timeZone", "Asia/Seoul")
        self.export(gold_run)
        self.assertEqual(self.csv_rows(gold_run, "interaction")[1][2], "2026-01-01T00:00:00.000000Z")
        self.assertEqual(self.spark.conf.get("spark.sql.session.timeZone"), "Asia/Seoul")

    def test_every_target_type_is_serialized_by_the_documented_rule(self):
        planning = split.planning
        columns = [("id", "STRING", StringType()), ("d", "DATE", DateType()), ("i", "INT", IntegerType()),
                   ("n", "LONG", LongType()), ("x", "DOUBLE", DoubleType()), ("b", "BOOLEAN", BooleanType()),
                   ("t", "TIMESTAMP", TimestampType()), ("memo", "STRING", StringType())]
        table = planning.TablePlan(
            name="TB_TYPES", pk=("id",), mappings=(), rules=(), foreign_keys=(),
            columns=tuple(planning.ColumnDef(n, t, True, n == "id", False) for n, t, _ in columns))
        texts = [("b", "2026-02-03", "1", "9000000000", "1.5E7", "true", "2026-02-03 04:05:06.7", 'x,"y"'),
                 ("a", None, None, None, None, None, None, "")]
        frame = split.literal_frame(self.spark, texts, StructType(
            [StructField(n, StringType()) for n, _, _ in columns]))
        frame = frame.select(*[F.col(n).cast(spark_type).alias(n) for n, _, spark_type in columns])
        pipeline = export_pipeline.TargetExportPipeline(self.store, store=self.lake, root=ONELAKE,
                                                        package_reader=self.lake)
        with mock.patch.object(pipeline, "_loaded_rows", return_value=frame):
            pipeline._export_target(table, 2, {}, {}, "out/TB_TYPES.csv")
        self.assertEqual(
            (self.lake.folder / "out/TB_TYPES.csv").read_bytes(),
            b'id,d,i,n,x,b,t,memo\r\na,,,,,,,""\r\n'
            b'b,2026-02-03,1,9000000000,15000000.0,true,2026-02-03T04:05:06.700000Z,"x,""y"""\r\n')


class ScopeTests(ExportTestCase):
    def test_a_later_run_does_not_leak_into_an_earlier_export_and_the_reverse(self):
        first = self.loaded()
        second = self.loaded(rows=[("x1", "c1", "m1", "20260201", "New"), ("x2", "z9", "m2", "20260202", "Zed")],
                             key="key-2")
        self.assertEqual(len(self.store.rows(split.CUSTOMER)), 4)  # cumulative Gold, c1 overwritten
        self.export(first)
        self.export(second)
        self.assertEqual(self.csv_rows(first, "customer")[1:], [["c1", "Al"], ["c2", "Bo"], ["c4", "Dorothy"]])
        self.assertEqual(self.csv_rows(second, "customer")[1:], [["c1", "New"], ["z9", "Zed"]])
        self.assertEqual([r[0] for r in self.csv_rows(second, "interaction")[1:]], ["m1", "m2"])

    def test_wrong_batch_customer_or_run_records_and_writes_nothing(self):
        gold_run = self.loaded()
        self.assert_rejected_export(settings.BATCH_MISMATCH, gold_run, batch="batch-002")
        self.assert_rejected_export(settings.CUSTOMER_UNVERIFIED, gold_run, customer="cust-2")
        self.assert_rejected_export(settings.GOLD_RUN_NOT_FOUND, "no-such-run")
        self.assert_rejected_export(settings.REQUEST_INVALID, gold_run, customer="../cust-1")
        self.assert_rejected_export(settings.REQUEST_INVALID, "")
        # Another customer's folder holding a different package does not verify the customer either.
        self.lake.put(settings.release_package_key("cust-2", BATCH_ID, "release-001", self.sha), self.text + " ")
        self.assert_rejected_export(settings.CUSTOMER_UNVERIFIED, gold_run, customer="cust-2")

    def test_an_unfinished_gold_load_is_rejected(self):
        gold_run = self.loaded()
        self.store.rows(config.GOLD_LOAD_RUN_TABLE)[0]["status"] = config.STATUS_RUNNING
        self.assert_rejected_export(settings.GOLD_RUN_NOT_FINISHED, gold_run)

    def test_rows_that_are_not_provably_this_loads_rows_are_not_exported(self):
        def other_batch(rows):
            rows[0]["batch_id"] = "batch-999"

        def extra_row(rows):
            rows.append(dict(rows[0], source_record_id="r99", customer_id="c99"))

        def swapped_record(rows):
            rows[0]["source_record_id"] = "r99"  # same count, but lineage does not know this record

        for index, change in enumerate((other_batch, extra_row, swapped_record)):
            with self.subTest(change=change.__name__):
                gold_run = self.loaded(key=f"key-{index + 1}")
                run_id = self.store.rows(config.GOLD_LOAD_RUN_TABLE)[-1]["mapping_run_id"]
                change_rows = [r for r in self.store.rows(split.CUSTOMER_CANDIDATE) if r["mapping_run_id"] == run_id]
                before = len(change_rows)
                change(change_rows)
                self.store.tables[split.CUSTOMER_CANDIDATE]["rows"] += change_rows[before:]
                summary = self.export(gold_run)
                self.assertEqual(summary["status"], settings.RESULT_PARTIALLY_FAILED)
                row = self.recorded(gold_run)["customer"]
                self.assertEqual((row["status"], row["error_code"], row["downloadable"], row["object_key"]),
                                 (settings.STATUS_EXPORT_FAILED, settings.ROWS_MISMATCH, False, None))
                self.assertEqual(self.lake.files(f"{PROJECT}/exports/{gold_run}"), ["interaction.csv"])


class EmptyAndFailedTests(ExportTestCase):
    def test_a_target_without_rows_has_a_status_and_no_file(self):
        gold_run = self.loaded(rows=[("r1", "c1", "n1", "not-a-date", "Al")])
        summary = self.export(gold_run)
        self.assertEqual(summary["status"], settings.RESULT_EXPORTED)
        self.assertEqual(self.statuses(summary), {"customer": "AVAILABLE", "interaction": "NO_ROWS"})
        row = self.recorded(gold_run)["interaction"]
        self.assertEqual((row["row_count"], row["downloadable"], row["object_key"], row["error_code"]),
                         (0, False, None, None))
        self.assertEqual(self.lake.files(f"{PROJECT}/exports/{gold_run}"), ["customer.csv"])
        export_pipeline.require_complete(summary)

    def test_nothing_to_load_exports_nothing_and_succeeds(self):
        gold_run = self.loaded(rows=[("r1", None, "n1", "20260101", "Al")])
        summary = self.export(gold_run)
        self.assertEqual((summary["status"], summary["gold_load_status"]),
                         (settings.RESULT_NOTHING_TO_EXPORT, config.STATUS_NOTHING_TO_LOAD))
        self.assertEqual(set(self.statuses(summary).values()), {settings.STATUS_NO_ROWS})
        self.assertEqual(self.lake.uploads, [])
        export_pipeline.require_complete(summary)

    def test_a_failed_gold_load_is_reported_apart_from_an_export_failure(self):
        run_id = self.map_run()["mapping_run_id"]
        self.store.inject("merge", split.INTERACTION)
        with self.assertRaises(errors.MappingError):
            self.load(run_id)
        gold_run = self.store.rows(config.GOLD_LOAD_RUN_TABLE)[0]["gold_load_run_id"]
        summary = self.export(gold_run)
        self.assertEqual(summary["status"], settings.RESULT_GOLD_LOAD_FAILED)
        self.assertEqual(set(self.statuses(summary).values()), {settings.STATUS_GOLD_LOAD_FAILED})
        self.assertEqual({(r["error_code"], r["downloadable"]) for r in self.recorded(gold_run).values()},
                         {(settings.GOLD_LOAD_NOT_COMPLETED, False)})
        self.assertEqual(self.lake.uploads, [])
        with self.assertRaisesRegex(export_pipeline.ExportError, settings.INCOMPLETE):
            export_pipeline.require_complete(summary)


class RetryTests(ExportTestCase):
    def test_a_partial_failure_is_recorded_and_a_retry_writes_only_the_failed_target(self):
        gold_run = self.loaded()
        gold_writes = self.gold_writes()
        self.lake.fail_upload.add("interaction.csv")
        summary = self.export(gold_run)
        self.assertEqual(summary["status"], settings.RESULT_PARTIALLY_FAILED)
        failed = self.recorded(gold_run)["interaction"]
        self.assertEqual((failed["status"], failed["error_code"], failed["downloadable"], failed["object_key"]),
                         (settings.STATUS_EXPORT_FAILED, settings.WRITE_FAILED, False, None))
        self.assertNotIn("secret-value", failed["error_detail"])
        # The partial upload is removed and no final file appears for the failed Target.
        self.assertEqual(self.lake.files(f"{PROJECT}/exports/{gold_run}"), ["customer.csv"])
        with self.assertRaisesRegex(export_pipeline.ExportError, "interaction=" + settings.WRITE_FAILED):
            export_pipeline.require_complete(summary)

        self.lake.uploads.clear()
        retried = self.export(gold_run)
        self.assertEqual((retried["status"], self.lake.uploads), (settings.RESULT_EXPORTED, ["interaction.csv"]))
        rows = self.recorded(gold_run)
        self.assertEqual({name: (r["status"], r["attempt_no"]) for name, r in rows.items()},
                         {"customer": ("AVAILABLE", 1), "interaction": ("AVAILABLE", 2)})

        self.lake.uploads.clear()
        writes = len(self.store.writes)
        again = self.export(gold_run)
        self.assertEqual((again["status"], self.lake.uploads, len(self.store.writes)),
                         (settings.RESULT_EXPORTED, [], writes))
        self.assertEqual(again["targets"], retried["targets"])
        self.assertEqual(self.lake.files(f"{PROJECT}/exports/{gold_run}"), ["customer.csv", "interaction.csv"])
        self.assertEqual(len(self.store.rows(settings.TARGET_EXPORT_TABLE)), 2)
        self.assertEqual(self.gold_writes(), gold_writes)  # the export never loads Gold

    def test_a_missing_changed_or_interrupted_file_is_written_again(self):
        gold_run = self.loaded()
        self.export(gold_run)
        original = self.csv_bytes(gold_run, "customer")
        folder = self.lake.folder / PROJECT / "exports" / gold_run
        (folder / "customer.csv").write_bytes(b"cut")
        self.recorded(gold_run)["interaction"]["status"] = settings.STATUS_EXPORTING
        self.lake.uploads.clear()
        self.assertEqual(self.export(gold_run)["status"], settings.RESULT_EXPORTED)
        self.assertEqual(sorted(self.lake.uploads), ["customer.csv", "interaction.csv"])
        self.assertEqual(self.csv_bytes(gold_run, "customer"), original)

    def test_a_file_with_the_wrong_stored_size_is_not_downloadable(self):
        gold_run = self.loaded()
        self.lake.truncate_on_move.add("customer.csv")
        summary = self.export(gold_run)
        self.assertEqual(summary["status"], settings.RESULT_PARTIALLY_FAILED)
        row = self.recorded(gold_run)["customer"]
        self.assertEqual((row["status"], row["downloadable"]), (settings.STATUS_EXPORT_FAILED, False))

    def test_a_target_is_recorded_as_not_downloadable_while_it_is_written(self):
        gold_run = self.loaded()
        seen = []
        upload = self.lake.upload

        def observe(local_path, uri):
            seen.append({n: (r["status"], r["downloadable"]) for n, r in self.recorded(gold_run).items()})
            upload(local_path, uri)

        with mock.patch.object(self.lake, "upload", observe):
            self.export(gold_run)
        self.assertEqual(seen[0], {"customer": ("EXPORTING", False), "interaction": ("PENDING", False)})
        self.assertEqual(seen[1], {"customer": ("AVAILABLE", True), "interaction": ("EXPORTING", False)})

    def test_another_customer_cannot_take_over_a_recorded_export(self):
        gold_run = self.loaded()
        self.export(gold_run)
        self.publish_package(customer="cust-2")
        self.lake.uploads.clear()
        self.assert_rejected_export(settings.CUSTOMER_UNVERIFIED, gold_run, customer="cust-2")


if __name__ == "__main__":
    unittest.main()
