"""silver_load 계약 테스트: Candidate → Silver 적재, 격리 0건, 재실행, 실패 후 재시도.

Fabric/Spark/Delta 없이 인메모리 가짜 Spark로 로직(상태 전이, 검증, 멱등성)을 검증한다.
실제 Delta 쓰기와 Fabric 노트북 실행은 이 테스트 범위 밖이다.
"""

import json
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "src" / "data_pipeline"))

try:
    import delta.tables  # noqa: F401
except ImportError:
    delta = types.ModuleType("delta")
    tables = types.ModuleType("delta.tables")
    tables.DeltaTable = object
    delta.tables = tables
    sys.modules["delta"] = delta
    sys.modules["delta.tables"] = tables

from data_pipeline.dq import dq_config, dq_runner  # noqa: E402
from data_pipeline.silver_load import silver_config, silver_loader, silver_repository  # noqa: E402

FILE_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
OTHER_FILE_ID = "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
BATCH_ID = "batch-1"
SCHEMA_ID = "schema-1"
SCHEMA_HASH = "hash-1"
DQ_RUN_ID = "11111111-2222-3333-4444-555555555555"
CANDIDATE = silver_config.candidate_table_identifier(FILE_ID)
SILVER = silver_config.silver_table_identifier(FILE_ID)


def candidate_rows(dq_run_id=DQ_RUN_ID, count=3):
    return [
        {"__maps_meta_file_id": FILE_ID, "__maps_meta_batch_id": BATCH_ID,
         "__maps_dq_run_id": dq_run_id, "name": f"n{i}"}
        for i in range(count)
    ]


class FakeWriter:
    def __init__(self, spark, rows):
        self.spark, self.rows = spark, rows
        self.options = {}

    def format(self, _):
        return self

    def mode(self, _):
        return self

    def option(self, key, value):
        self.options[key] = value
        return self

    def saveAsTable(self, name):
        if name in self.spark.fail_on:
            raise self.spark.fail_on[name]
        self.spark.tables[name] = [dict(row) for row in self.rows]
        self.spark.writes.append(name)
        # Every publication is one Delta commit; remember the token it carried.
        self.spark.commits.append((name, self.options.get("userMetadata")))


class FakeFrame:
    def __init__(self, spark, rows):
        self.spark, self.rows = spark, rows
        self.write = FakeWriter(spark, rows)

    def filter(self, *_):  # 테스트 데이터는 항상 하나의 file/batch 범위다.
        return self

    def select(self, *_):
        return FakeFrame(self.spark, [(row["__maps_dq_run_id"],) for row in self.rows])

    def distinct(self):
        return FakeFrame(self.spark, sorted(set(self.rows)))

    def collect(self):
        return list(self.rows)

    def count(self):
        return len(self.rows)


class FakeSpark:
    """Delta 테이블 대신 dict를 쓰는 최소 Spark. 읽은 테이블 이름을 reads에 남긴다."""

    def __init__(self):
        self.tables = {}
        self.writes = []
        self.reads = []
        self.dropped = []
        self.fail_on = {}
        self.commits = []  # (table, userMetadata) in commit order; index == Delta version
        self.catalog = self

    def tableExists(self, name):
        return name in self.tables

    def table(self, name):
        self.reads.append(name)
        return FakeFrame(self, [dict(row) for row in self.tables[name]])

    def sql(self, statement):
        if statement.startswith("DROP TABLE IF EXISTS "):
            name = statement.split()[-1]
            self.tables.pop(name, None)
            self.dropped.append(name)


class FakeHistory:
    """silver_loader가 쓰는 DQ/적재 이력 접근을 인메모리로 대체한다."""

    def __init__(self, dq_run_id=DQ_RUN_ID):
        self.dq_publication = (
            {"dq_run_id": dq_run_id, "attempt_no": 1, "schema_id": SCHEMA_ID} if dq_run_id else None
        )
        self.load_rows = []
        self.fail_history_status = None
        self.schema_hash = SCHEMA_HASH

    def lookup_registered_schema(self, _spark, file_id, schema_id):
        return schema_id, self.schema_hash

    def find_commit_version(self, spark, table, token):
        versions = [i for i, (t, tok) in enumerate(spark.commits) if t == table and tok == token]
        if len(versions) != 1:
            raise silver_repository.VersionAttributionError(f"found {len(versions)} commits")
        return versions[0]

    def read_at_version(self, spark, table, _version):
        return FakeFrame(spark, [dict(row) for row in spark.tables[table]])

    def latest_candidate_publication(self, _spark, file_id, batch_id):
        return self.dq_publication

    def load_attempts(self, _spark, run_id):
        latest = {}
        for row in self.load_rows:
            if row["silver_load_run_id"] == run_id:
                latest[row["attempt_no"]] = row
        return [dict(row) for row in latest.values()]

    def upsert_load_history(self, _spark, record):
        if record["run_status"] == self.fail_history_status:
            raise RuntimeError("history down")
        self.load_rows = [
            r for r in self.load_rows
            if not (r["silver_load_run_id"] == record["silver_load_run_id"]
                    and r["attempt_no"] == record["attempt_no"])
        ]
        self.load_rows.append(dict(record))

    def statuses(self):
        return [(r["attempt_no"], r["run_status"]) for r in self.load_rows]


class SilverLoadTestCase(unittest.TestCase):
    def setUp(self):
        self.spark = FakeSpark()
        self.history = FakeHistory()
        for target, name in (
            ("latest_candidate_publication", "latest_candidate_publication"),
            ("load_attempts", "load_attempts"),
            ("upsert_load_history", "upsert_load_history"),
            ("lookup_registered_schema", "lookup_registered_schema"),
            ("find_commit_version", "find_commit_version"),
            ("read_at_version", "read_at_version"),
        ):
            patcher = mock.patch.object(silver_loader, target, getattr(self.history, name))
            patcher.start()
            self.addCleanup(patcher.stop)
        patcher = mock.patch.object(silver_loader, "F", mock.MagicMock())
        patcher.start()
        self.addCleanup(patcher.stop)

    def put_candidate(self, rows=None):
        self.spark.tables[CANDIDATE] = rows if rows is not None else candidate_rows()

    def load(self, file_id=FILE_ID):
        return silver_loader.load_file_to_silver(
            self.spark, pipeline_run_id="run-1", batch_id=BATCH_ID, file_id=file_id
        )


class CandidateToSilverTests(SilverLoadTestCase):
    def test_load_copies_candidate_rows_into_silver_and_records_history(self):
        self.put_candidate()
        result = self.load()
        self.assertEqual(result["status"], "LOADED")
        self.assertEqual(result["loaded_row_count"], 3)
        self.assertEqual(self.spark.tables[SILVER], candidate_rows())
        self.assertEqual(self.history.statuses(), [(1, "SUCCEEDED")])
        record = self.history.load_rows[0]
        self.assertEqual(record["loaded_row_count"], 3)
        self.assertEqual(record["dq_run_id"], DQ_RUN_ID)
        self.assertEqual(record["candidate_table"], CANDIDATE)
        self.assertEqual(record["silver_table"], SILVER)

    def test_silver_is_created_only_by_the_load_and_staging_is_removed(self):
        self.put_candidate()
        self.assertNotIn(SILVER, self.spark.tables)
        self.load()
        self.assertIn(SILVER, self.spark.tables)
        self.assertEqual([n for n in self.spark.tables if "__staging_" in n], [])
        self.assertTrue(any("__staging_" in n for n in self.spark.dropped))

    def test_candidate_is_left_untouched(self):
        self.put_candidate()
        before = [dict(r) for r in self.spark.tables[CANDIDATE]]
        self.load()
        self.assertEqual(self.spark.tables[CANDIDATE], before)
        self.assertNotIn(CANDIDATE, self.spark.writes)


class ZeroQuarantineTests(SilverLoadTestCase):
    def test_load_does_not_depend_on_quarantine(self):
        # 격리 테이블이 아예 없는(=격리 0건) 상태에서도 동일하게 적재된다.
        self.put_candidate()
        self.assertFalse(any("quarantine" in name for name in self.spark.tables))
        self.assertEqual(self.load()["status"], "LOADED")
        self.assertFalse(any("quarantine" in name for name in self.spark.reads))

    def test_empty_candidate_is_loaded_as_empty_silver(self):
        self.put_candidate([])
        result = self.load()
        self.assertEqual(result["status"], "LOADED")
        self.assertEqual(self.spark.tables[SILVER], [])
        self.assertEqual(self.history.load_rows[0]["loaded_row_count"], 0)


class RerunTests(SilverLoadTestCase):
    def test_second_run_is_skipped_without_writes_or_new_history(self):
        self.put_candidate()
        self.load()
        writes, history = list(self.spark.writes), list(self.history.load_rows)
        result = self.load()
        self.assertEqual(result["status"], "SKIPPED")
        self.assertEqual(self.spark.writes, writes)
        self.assertEqual(self.history.load_rows, history)
        self.assertEqual(self.spark.tables[SILVER], candidate_rows())  # 중복 행 없음

    def test_reload_when_silver_was_removed_after_success(self):
        self.put_candidate()
        self.load()
        del self.spark.tables[SILVER]
        result = self.load()
        self.assertEqual(result["status"], "LOADED")
        self.assertEqual(self.history.statuses(), [(1, "SUCCEEDED"), (2, "SUCCEEDED")])
        self.assertEqual(len(self.spark.tables[SILVER]), 3)

    def test_reload_when_silver_row_count_drifted(self):
        self.put_candidate()
        self.load()
        self.spark.tables[SILVER].append(dict(candidate_rows(count=1)[0]))
        self.assertEqual(self.load()["status"], "LOADED")
        self.assertEqual(len(self.spark.tables[SILVER]), 3)  # 덮어쓰기라 중복이 쌓이지 않는다

    def test_new_dq_run_replaces_silver_with_new_candidate(self):
        self.put_candidate()
        self.load()
        new_run = "99999999-2222-3333-4444-555555555555"
        self.history.dq_publication = {"dq_run_id": new_run, "attempt_no": 1, "schema_id": SCHEMA_ID}
        self.put_candidate(candidate_rows(new_run, count=5))
        result = self.load()
        self.assertEqual(result["status"], "LOADED")
        self.assertEqual({r["__maps_dq_run_id"] for r in self.spark.tables[SILVER]}, {new_run})
        self.assertEqual(len(self.spark.tables[SILVER]), 5)


class FailureAndRetryTests(SilverLoadTestCase):
    def test_publish_failure_keeps_previous_silver_and_candidate_then_retry_succeeds(self):
        self.put_candidate()
        previous = candidate_rows("00000000-0000-0000-0000-000000000000", count=2)
        self.spark.tables[SILVER] = previous
        self.spark.fail_on[SILVER] = RuntimeError("delta write failed")
        with self.assertRaises(RuntimeError):
            self.load()
        self.assertEqual(self.spark.tables[SILVER], previous)  # 이전 Silver 보존
        self.assertEqual(len(self.spark.tables[CANDIDATE]), 3)  # Candidate 보존
        self.assertEqual([n for n in self.spark.tables if "__staging_" in n], [])
        self.assertEqual(self.history.statuses(), [(1, "FAILED")])
        self.assertEqual(self.history.load_rows[0]["failed_stage"], "PUBLISH")
        self.assertEqual(self.history.load_rows[0]["error_code"], "RuntimeError")

        del self.spark.fail_on[SILVER]
        result = self.load()
        self.assertEqual(result["status"], "LOADED")
        self.assertEqual(self.history.statuses(), [(1, "FAILED"), (2, "SUCCEEDED")])
        self.assertEqual(self.spark.tables[SILVER], candidate_rows())

    def test_staging_failure_leaves_no_silver_and_is_retryable(self):
        self.put_candidate()
        # 스테이징 이름은 실행 ID에 의존하므로 모든 staging 쓰기를 실패시킨다.
        original = FakeWriter.saveAsTable

        def failing(writer, name):
            if "__staging_" in name:
                raise OSError("storage unavailable")
            return original(writer, name)

        with mock.patch.object(FakeWriter, "saveAsTable", failing):
            with self.assertRaises(OSError):
                self.load()
        self.assertNotIn(SILVER, self.spark.tables)
        self.assertEqual(self.history.load_rows[0]["failed_stage"], "STAGING_WRITE")
        self.assertEqual(self.load()["status"], "LOADED")
        self.assertEqual(self.history.statuses(), [(1, "FAILED"), (2, "SUCCEEDED")])

    def test_original_error_survives_history_failure(self):
        self.put_candidate()
        self.spark.fail_on[SILVER] = ValueError("boom")
        self.history.fail_history_status = "FAILED"
        with self.assertRaises(ValueError) as ctx:
            self.load()
        self.assertEqual(str(ctx.exception), "boom")


class PublicationManifestTests(SilverLoadTestCase):
    """The four columns the web team reads from silver_load_history."""

    def test_success_records_snapshot_version_copy_status_and_candidate_count(self):
        self.put_candidate()
        result = self.load()
        record = self.history.load_rows[0]
        self.assertEqual(record["copy_status"], silver_config.COPY_COMPLETED)
        self.assertEqual(record["candidate_row_count"], 3)
        self.assertEqual(record["loaded_row_count"], record["candidate_row_count"])
        self.assertTrue(record["silver_snapshot_id"])
        self.assertEqual(record["silver_snapshot_id"], result["silver_snapshot_id"])
        # The version is the commit carrying THIS attempt's token, not merely the newest one.
        token = f"maps-silver-snapshot:{record['silver_snapshot_id']}"
        self.assertEqual(self.spark.commits[record["silver_delta_version"]], (SILVER, token))
        self.assertEqual(record["schema_hash"], SCHEMA_HASH)

    def test_running_row_is_written_first_with_pending_copy_and_no_version(self):
        self.put_candidate()
        seen = []
        original = self.history.upsert_load_history

        def spy(spark, record):
            seen.append(dict(record))
            return original(spark, record)

        with mock.patch.object(silver_loader, "upsert_load_history", spy):
            self.load()
        self.assertEqual(seen[0]["run_status"], "RUNNING")
        self.assertEqual(seen[0]["copy_status"], silver_config.COPY_PENDING)
        self.assertIsNone(seen[0]["silver_delta_version"])
        self.assertEqual(seen[0]["candidate_row_count"], 3)
        self.assertEqual(seen[0]["silver_snapshot_id"], seen[1]["silver_snapshot_id"])

    def test_publish_failure_records_failed_copy_without_version(self):
        self.put_candidate()
        self.spark.fail_on[SILVER] = RuntimeError("delta write failed")
        with self.assertRaises(RuntimeError):
            self.load()
        record = self.history.load_rows[0]
        self.assertEqual(record["copy_status"], silver_config.COPY_FAILED)
        self.assertIsNone(record["silver_delta_version"])
        self.assertEqual(record["candidate_row_count"], 3)

    def test_unattributable_version_fails_the_attempt_after_a_completed_copy(self):
        self.put_candidate()
        with mock.patch.object(
            silver_loader, "find_commit_version",
            side_effect=silver_repository.VersionAttributionError("none"),
        ):
            with self.assertRaises(silver_repository.VersionAttributionError):
                self.load()
        record = self.history.load_rows[0]
        self.assertEqual(record["run_status"], "FAILED")
        self.assertEqual(record["failed_stage"], "VERSION_ATTRIBUTION")
        self.assertEqual(record["copy_status"], silver_config.COPY_COMPLETED)  # the write did return
        self.assertIsNone(record["silver_delta_version"])  # never a version that is not proven

    def test_each_reload_gets_its_own_snapshot_and_version(self):
        self.put_candidate()
        self.load()
        del self.spark.tables[SILVER]
        self.load()
        first, second = self.history.load_rows
        self.assertNotEqual(first["silver_snapshot_id"], second["silver_snapshot_id"])
        self.assertNotEqual(first["silver_delta_version"], second["silver_delta_version"])

    def test_legacy_succeeded_row_without_manifest_is_reloaded_not_skipped(self):
        self.put_candidate()
        self.load()
        legacy = self.history.load_rows[0]
        for column in ("silver_snapshot_id", "silver_delta_version", "copy_status"):
            legacy[column] = None
        self.assertEqual(self.load()["status"], "LOADED")

    def test_history_schema_and_additive_columns_cover_the_four_fields(self):
        names = {field.name: field for field in silver_repository._HISTORY_SCHEMA.fields}
        for column in ("silver_delta_version", "silver_snapshot_id", "copy_status", "candidate_row_count"):
            self.assertIn(column, names)
            self.assertTrue(names[column].nullable, column)  # legacy rows stay valid
            self.assertIn(column, silver_repository._ADDED_COLUMNS)


class CandidateReadinessTests(SilverLoadTestCase):
    def test_no_published_dq_run_fails_without_writing(self):
        self.put_candidate()
        self.history.dq_publication = None
        with self.assertRaises(silver_loader.CandidateNotReadyError):
            self.load()
        self.assertEqual(self.spark.writes, [])
        self.assertEqual(self.history.load_rows, [])

    def test_missing_candidate_table_fails(self):
        with self.assertRaises(silver_loader.CandidateNotReadyError):
            self.load()
        self.assertEqual(self.spark.writes, [])

    def test_candidate_from_a_different_dq_run_is_rejected(self):
        self.put_candidate(candidate_rows("99999999-2222-3333-4444-555555555555"))
        with self.assertRaises(silver_loader.CandidateNotReadyError) as ctx:
            self.load()
        self.assertIn("Rerun technical_dq", str(ctx.exception))
        self.assertNotIn(SILVER, self.spark.tables)


class RunSilverLoadTests(SilverLoadTestCase):
    def test_continues_after_a_failed_file_and_raises_with_summary(self):
        self.put_candidate()  # OTHER_FILE_ID에는 Candidate가 없다
        with self.assertRaises(silver_loader.SilverLoadError) as ctx:
            silver_loader.run_silver_load(
                self.spark, pipeline_run_id="run-1", batch_id=BATCH_ID,
                file_ids=[OTHER_FILE_ID, FILE_ID],
            )
        summary = {item["file_id"]: item["status"] for item in ctx.exception.summary}
        self.assertEqual(summary, {OTHER_FILE_ID: "FAILED", FILE_ID: "LOADED"})
        self.assertIn(SILVER, self.spark.tables)

    def test_all_files_loaded_returns_summary(self):
        self.put_candidate()
        summary = silver_loader.run_silver_load(
            self.spark, pipeline_run_id="run-1", batch_id=BATCH_ID, file_ids=[FILE_ID]
        )
        self.assertEqual([item["status"] for item in summary], ["LOADED"])


class HelperTests(unittest.TestCase):
    def test_parse_file_ids_accepts_json_and_csv_and_dedupes(self):
        self.assertEqual(silver_loader.parse_file_ids('["a", "b", "a"]'), ["a", "b"])
        self.assertEqual(silver_loader.parse_file_ids("a, b ,,b"), ["a", "b"])
        self.assertEqual(silver_loader.parse_file_ids(["a"]), ["a"])
        for bad in ("[]", "", "  "):
            with self.assertRaises(ValueError):
                silver_loader.parse_file_ids(bad)

    def test_load_run_id_is_deterministic_per_batch_file_and_dq_run(self):
        a = silver_loader.silver_load_run_id("b", "f", "d")
        self.assertEqual(a, silver_loader.silver_load_run_id("b", "f", "d"))
        self.assertNotEqual(a, silver_loader.silver_load_run_id("b", "f", "d2"))
        self.assertNotEqual(a, silver_loader.silver_load_run_id("b2", "f", "d"))

    def test_required_identifiers_are_validated(self):
        with self.assertRaises(ValueError):
            silver_loader.load_file_to_silver(
                FakeSpark(), pipeline_run_id="", batch_id=BATCH_ID, file_id=FILE_ID
            )
        with self.assertRaises(ValueError):
            silver_config.silver_table_identifier("bad id;drop")


class RepositoryTests(unittest.TestCase):
    class Row(dict):
        def asDict(self, recursive=True):
            return dict(self)

    def test_latest_candidate_publication_picks_newest_successful_publication(self):
        from datetime import datetime
        rows = [
            self.Row(dq_run_id="old", attempt_no=1, completed_at=datetime(2026, 1, 1)),
            self.Row(dq_run_id="new", attempt_no=1, completed_at=datetime(2026, 2, 1)),
        ]
        spark = mock.MagicMock()
        spark.catalog.tableExists.return_value = True
        spark.table.return_value.filter.return_value.collect.return_value = rows
        with mock.patch.object(silver_repository, "F", mock.MagicMock()):
            found = silver_repository.latest_candidate_publication(spark, FILE_ID, BATCH_ID)
        self.assertEqual(found["dq_run_id"], "new")

    def test_latest_candidate_publication_is_none_without_history_table(self):
        spark = mock.MagicMock()
        spark.catalog.tableExists.return_value = False
        self.assertIsNone(silver_repository.latest_candidate_publication(spark, FILE_ID, BATCH_ID))


class WriterReaderContractTests(unittest.TestCase):
    """DQ(writer)와 silver_load(reader)의 이름·컬럼 계약이 어긋나지 않는지 확인한다."""

    def test_candidate_location_matches_dq_output(self):
        self.assertEqual(silver_config.CANDIDATE_LAKEHOUSE_NAME, dq_config.CANDIDATE_LAKEHOUSE_NAME)
        self.assertEqual(silver_config.CANDIDATE_SCHEMA, dq_config.CANDIDATE_SCHEMA)
        self.assertEqual(silver_config.CANDIDATE_TABLE_PREFIX, dq_config.CANDIDATE_TABLE_PREFIX)
        self.assertEqual(silver_config.CANDIDATE_PUBLISHED, dq_config.CANDIDATE_PUBLISHED)
        self.assertEqual(
            silver_config.candidate_table_identifier(FILE_ID),
            f"{dq_config.CANDIDATE_LAKEHOUSE_NAME}__{dq_config.CANDIDATE_SCHEMA}."
            f"{dq_runner.candidate_table_name(FILE_ID)}",
        )

    def test_history_table_and_lineage_columns_match_dq(self):
        self.assertEqual(silver_config.DQ_RUN_HISTORY_TABLE, dq_config.DQ_RUN_HISTORY_TABLE)
        self.assertEqual(silver_config.FILE_ID_COLUMN, dq_runner.FILE_ID_COLUMN)
        self.assertEqual(silver_config.BATCH_ID_COLUMN, dq_runner.BATCH_ID_COLUMN)
        self.assertEqual(silver_config.DQ_RUN_ID_COLUMN, dq_runner.DQ_RUN_ID_COLUMN)

    def test_silver_keeps_the_previous_per_file_location(self):
        self.assertEqual(SILVER, f"LH_MAPS_SILVER__dbo.silver_file_{FILE_ID.replace('-', '')}")


class RepositoryLayoutTests(unittest.TestCase):
    """silver_load는 Development_bolyun에만 있고 기존 파이프라인에는 연결하지 않는다."""

    NOTEBOOK = "006_silver_load_blk.Notebook"

    def test_notebook_is_in_development_and_validation_but_not_baseline(self):
        for folder, name in (("Development_bolyun", self.NOTEBOOK), ("Data_Pipeline_Validation", "silver_load.Notebook")):
            self.assertTrue((ROOT / "fabric" / folder / name / "notebook-content.py").is_file(), folder)
        hits = [p for p in (ROOT / "fabric" / "Baseline").rglob("*") if "silver_load" in p.name.lower()]
        self.assertEqual(hits, [])

    def test_validation_copy_matches_development_and_has_its_own_logical_id(self):
        dev = ROOT / "fabric/Development_bolyun" / self.NOTEBOOK
        val = ROOT / "fabric/Data_Pipeline_Validation/silver_load.Notebook"
        for relative in ("notebook-content.py", "Resources/builtin/silver_load/silver_loader.py",
                         "Resources/builtin/silver_load/silver_repository.py",
                         "Resources/builtin/silver_load/silver_config.py"):
            self.assertEqual((val / relative).read_text(encoding="utf-8"),
                             (dev / relative).read_text(encoding="utf-8"), relative)
        dq_dev = ROOT / "fabric/Development_bolyun/005_dq_run_blk.Notebook"
        dq_val = ROOT / "fabric/Data_Pipeline_Validation/technical_dq.Notebook"
        for relative in ("notebook-content.py", "Resources/builtin/dq/dq_config.py",
                         "Resources/builtin/dq/dq_orchestrator.py", "Resources/builtin/dq/dq_runner.py",
                         "Resources/builtin/dq/dq_repository.py", "Resources/builtin/dq/technical_rules.py",
                         "Resources/builtin/dq/spark_worker_functions.py"):
            self.assertEqual((dq_val / relative).read_text(encoding="utf-8"),
                             (dq_dev / relative).read_text(encoding="utf-8"), relative)
        ids = [json.loads((d / ".platform").read_text(encoding="utf-8"))["config"]["logicalId"] for d in (dev, val)]
        self.assertNotEqual(ids[0], ids[1])

    def test_platform_item_is_a_notebook_with_unique_logical_id(self):
        platform = json.loads(
            (ROOT / "fabric/Development_bolyun" / self.NOTEBOOK / ".platform").read_text(encoding="utf-8")
        )
        self.assertEqual(platform["metadata"]["type"], "Notebook")
        ids = {
            json.loads(p.read_text(encoding="utf-8"))["config"]["logicalId"]
            for p in (ROOT / "fabric").rglob(".platform")
            if self.NOTEBOOK not in str(p) and p.read_text(encoding="utf-8").strip().startswith("{")
            and "logicalId" in p.read_text(encoding="utf-8")
        }
        self.assertNotIn(platform["config"]["logicalId"], ids)

    def test_notebook_parameters_and_no_candidate_deletion(self):
        content = (ROOT / "fabric/Development_bolyun" / self.NOTEBOOK / "notebook-content.py").read_text(encoding="utf-8")
        for parameter in ("pipeline_run_id", "batch_id", "file_ids"):
            self.assertIn(f"{parameter} =", content)
        self.assertIn("run_silver_load(", content)
        self.assertIn("notebookutils.nbResPath", content)
        self.assertNotIn("quarantine", content.replace("격리(quarantine) 건수는 보지 않는다", ""))

    def test_existing_pipelines_do_not_call_silver_load(self):
        platform = json.loads(
            (ROOT / "fabric/Development_bolyun" / self.NOTEBOOK / ".platform").read_text(encoding="utf-8")
        )
        logical_id = platform["config"]["logicalId"]
        for pipeline in (ROOT / "fabric").rglob("pipeline-content.json"):
            self.assertNotIn(logical_id, pipeline.read_text(encoding="utf-8"), str(pipeline))

    def test_dq_code_no_longer_references_silver_tables(self):
        for path in (
            ROOT / "src/data_pipeline/dq/dq_orchestrator.py",
            ROOT / "src/data_pipeline/dq/dq_runner.py",
            ROOT / "src/data_pipeline/dq/dq_config.py",
            ROOT / "fabric/Development_bolyun/005_dq_run_blk.Notebook/notebook-content.py",
        ):
            text = path.read_text(encoding="utf-8")
            self.assertNotIn("silver_file_", text, path.name)
            self.assertNotIn("LH_MAPS_SILVER.dbo", text, path.name)


if __name__ == "__main__":
    unittest.main()
