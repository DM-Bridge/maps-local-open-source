# 2026-12-21(월) [Gold 적재 뒤 CSV 내보내기와 파일 저장 범위를 확인하려고] 파일 추가
import importlib.util
import tempfile
from pathlib import Path
from types import ModuleType
from unittest import TestCase
from unittest.mock import Mock, patch
from uuid import uuid4

RUN = str(uuid4())
KEY = "customers/c1/projects/b1"


def load_runner(delivery, exports):
    config = ModuleType("data_pipeline.mapping_run.mapping_config")
    config.GOLD_LOAD_COMPLETED_STATUSES = ("GOLD_LOADED", "NOTHING_TO_LOAD")
    authorization = ModuleType("data_pipeline.mapping_run.backend_authorization")
    authorization.BackendExecutionClient = Mock()
    authorization.LOCAL_DELIVERY_URI = "file:///fixture"
    contracts = ModuleType("data_pipeline.mapping_run.mapping_contracts")
    contracts.ExecutionRequest = Mock()
    bridge = ModuleType("data_pipeline.mapping_run.notebook_bridge")
    bridge.run_authorized_gold_load = Mock()
    package = ModuleType("data_pipeline.mapping_run")
    package.mapping_config = config
    mapping_runner = ModuleType("mapping_runner")
    mapping_runner.DELIVERY = delivery
    mapping_runner.LocalDeliveryReader = Mock()
    mapping_runner.worker_token = Mock()
    stubs = {item.__name__: item for item in (package, config, authorization, contracts, bridge, mapping_runner)}
    spec = importlib.util.spec_from_file_location("gold_runner", Path(__file__).with_name("gold_runner.py"))
    module = importlib.util.module_from_spec(spec)
    with patch.dict("sys.modules", stubs), patch.dict("os.environ", {"MAPS_EXPORT_ROOT": str(exports)}):
        spec.loader.exec_module(module)
    return module, bridge.run_authorized_gold_load


class GoldRunnerTests(TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.delivery, self.exports = Path(folder.name, "delivery"), Path(folder.name, "exports")
        (self.delivery / KEY / "mapping_release").mkdir(parents=True)
        (self.delivery / KEY / "mapping_release" / "package.json").write_text("{}", encoding="utf-8")
        self.runner, self.load = load_runner(self.delivery, self.exports)
        self.store = self.runner.LocalFileStore()
        self.base = "file:///fixture/" + KEY

    def test_export_files_go_to_the_writable_root_and_the_package_is_only_read(self):
        staged = Path(self.exports, "source.csv")
        staged.parent.mkdir(parents=True)
        staged.write_bytes(b"id\n1\n")
        staging = f"{self.base}/exports/run-1/_staging/t.csv.abc"
        final = f"{self.base}/exports/run-1/t.csv"
        self.store.upload(str(staged), staging)
        self.assertEqual(self.store.size(staging), 5)
        self.store.move(staging, final)
        self.assertIsNone(self.store.size(staging))
        self.assertEqual((self.exports / KEY / "exports" / "run-1" / "t.csv").read_bytes(), b"id\n1\n")
        self.assertFalse((self.delivery / KEY / "exports").exists())
        self.assertEqual(self.store.directories(f"{self.base}/exports"), ["run-1"])
        self.assertEqual(self.store.size(f"{self.base}/mapping_release/package.json"), 2)
        self.store.delete(final)
        self.assertIsNone(self.store.size(final))

    def test_nothing_outside_the_export_folder_can_be_written(self):
        source = Path(self.exports, "source.csv")
        source.parent.mkdir(parents=True)
        source.write_bytes(b"x")
        for uri in (f"{self.base}/mapping_release/package.json", f"{self.base}/other.csv",
                    "file:///fixture/customers/c1/projects/b1/exports", f"{self.base}/exports/../mapping_release/package.json",
                    "file:///elsewhere/x.csv"):
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                self.store.upload(str(source), uri)
        with self.assertRaises(ValueError):
            self.store.delete(f"{self.base}/mapping_release/package.json")
        self.assertEqual((self.delivery / KEY / "mapping_release" / "package.json").read_text(encoding="utf-8"), "{}")

    def run_job(self, status, exported=None):
        self.load.return_value = {"status": status, "gold_load_run_id": "g1", "customer_id": "c1", "batch_id": "b1"}
        timings = {}
        with patch.object(self.runner, "export_csv", return_value=exported or {"status": "EXPORTED", "targets": []}) as export:
            result = self.runner.run(Mock(), {"request": {"batchId": "b1"}, "mappingRunId": RUN}, "job-1", timings)
        return result, export, timings

    def test_a_completed_load_is_exported_and_reports_the_export_status(self):
        for status in ("GOLD_LOADED", "NOTHING_TO_LOAD"):
            with self.subTest(status=status):
                result, export, timings = self.run_job(status)
                export.assert_called_once()
                self.assertEqual(result["export"]["status"], "EXPORTED")
                self.assertEqual(timings["exportStatus"], "EXPORTED")

    def test_already_loaded_runs_use_the_recorded_result_status(self):
        self.load.return_value = {"status": "ALREADY_LOADED", "result_status": "GOLD_LOADED", "gold_load_run_id": "g1",
                                  "customer_id": "c1", "batch_id": "b1"}
        with patch.object(self.runner, "export_csv", return_value={"status": "EXPORTED"}) as export:
            self.runner.run(Mock(), {"request": {}, "mappingRunId": RUN}, "job-1", {})
        export.assert_called_once()

    def test_an_unfinished_or_failed_load_is_not_exported(self):
        result, export, _ = self.run_job("ROLLBACK_REQUIRED")
        export.assert_not_called()
        self.assertNotIn("export", result)
        self.load.side_effect = RuntimeError("load failed")
        with patch.object(self.runner, "export_csv") as export, self.assertRaises(RuntimeError):
            self.runner.run(Mock(), {"request": {}, "mappingRunId": RUN}, "job-1", {})
        export.assert_not_called()

    def test_the_mapping_run_id_must_be_a_canonical_uuid(self):
        with self.assertRaises(ValueError):
            self.runner.run(Mock(), {"request": {}, "mappingRunId": RUN.upper()}, "job-1", {})
        self.load.assert_not_called()
