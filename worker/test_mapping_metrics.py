import importlib.util
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch


def load_runner():
    authorization = ModuleType("data_pipeline.mapping_run.backend_authorization")
    authorization.BackendExecutionClient = type("BackendExecutionClient", (), {"call": Mock()})
    authorization.LOCAL_DELIVERY_URI = "file:///fixture"
    contracts = ModuleType("data_pipeline.mapping_run.mapping_contracts")
    contracts.ExecutionRequest = object
    bridge = ModuleType("data_pipeline.mapping_run.notebook_bridge")
    bridge.run_authorized_mapping = Mock()
    spec = importlib.util.spec_from_file_location("mapping_runner", Path(__file__).with_name("mapping_runner.py"))
    module = importlib.util.module_from_spec(spec)
    with patch.dict("sys.modules", {item.__name__: item for item in (authorization, contracts, bridge)}):
        spec.loader.exec_module(module)
    return module


class MappingMetricsTests(TestCase):
    def setUp(self):
        self.runner = load_runner()
        self.context = Mock()
        self.context.getLocalProperty.return_value = "previous"
        self.context.statusTracker.return_value.getJobIdsForGroup.return_value = [6, 6, 7]
        self.spark = SimpleNamespace(sparkContext=self.context)

    def test_group_counts_distinct_jobs_and_restores_existing_property(self):
        timings = {}
        with self.runner.mapping_job_metrics(self.spark, "dispatch", timings):
            self.context.setLocalProperty.assert_called_once_with("spark.jobGroup.id", "maps-stage13-dispatch")
        self.context.statusTracker.return_value.getJobIdsForGroup.assert_called_once_with("maps-stage13-dispatch")
        self.context.setLocalProperty.assert_called_with("spark.jobGroup.id", "previous")
        self.assertEqual(timings, {"sparkJobsObserved": 2})

    def test_tracker_failure_preserves_original_error_and_restores_property(self):
        timings = {}
        self.context.statusTracker.side_effect = RuntimeError("tracker unavailable")
        with self.assertRaisesRegex(ValueError, "mapping failed"):
            with self.runner.mapping_job_metrics(self.spark, "dispatch", timings):
                raise ValueError("mapping failed")
        self.context.setLocalProperty.assert_called_with("spark.jobGroup.id", "previous")
        self.assertEqual(timings, {"sparkJobsObserved": None})

    def test_group_setup_failure_does_not_prevent_work(self):
        timings = {}
        self.context.getLocalProperty.side_effect = RuntimeError("context unavailable")
        with self.runner.mapping_job_metrics(self.spark, "dispatch", timings):
            self.assertIsNone(timings["sparkJobsObserved"])
        self.context.statusTracker.assert_not_called()

    def test_claim_to_preparation_does_not_include_http_round_trips(self):
        client = self.runner.TimedExecutionClient.__new__(self.runner.TimedExecutionClient)
        client.timings = {}
        client.claim_finished_at = None
        with patch.object(self.runner, "monotonic", side_effect=[10, 12, 12, 17, 20]):
            client.call("claim")
            client.call("preparation")
        self.assertEqual(client.timings, {
            "claimToPreparationMs": 5000,
            "authorizationHttp": {
                "claim": {"count": 1, "elapsedMs": 2000},
                "preparation": {"count": 1, "elapsedMs": 3000},
            },
        })
