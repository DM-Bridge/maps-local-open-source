"""Execution control flow of ``MappingExecutionPipeline`` with fake history; no Spark job, no writes.

Covers what the web/backend relies on when it calls the pipeline: what is rejected before anything
is recorded, how a re-sent request is treated, and that a failure is recorded and surfaced instead of
being reported as success. Row-level transformation, Gold MERGE and Delta time travel are NOT
exercised here; they have not been verified on Fabric.
"""
import sys
import json
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from test_mapping_run import REQUEST, stub_delta  # noqa: E402

stub_delta()
from data_pipeline.mapping_run import mapping_config as config  # noqa: E402
from data_pipeline.mapping_run import gold_load  # noqa: E402
from data_pipeline.mapping_run import mapping_contracts as contracts  # noqa: E402
from data_pipeline.mapping_run import mapping_engine as engine_module  # noqa: E402
from data_pipeline.mapping_run import mapping_errors as errors  # noqa: E402
from data_pipeline.mapping_run import mapping_pipeline as pipeline_module  # noqa: E402
from data_pipeline.mapping_run import mapping_repository as repository  # noqa: E402


class FakeConf:
    def __init__(self):
        self.values = {}

    def get(self, key):
        return self.values[key]

    def set(self, key, value):
        self.values[key] = value

    def unset(self, key):
        self.values.pop(key, None)


class FakeSpark:
    def __init__(self):
        self.conf = FakeConf()


class FakeRecorder:
    """Stands in for RunRecorder: keeps what would have been written to mapping_run / stage events."""

    instances = []
    fail_on_failed_update = False

    def __init__(self, spark, run):
        self.run = dict(run)
        self.events = []
        FakeRecorder.instances.append(self)

    def save_run(self):
        pass

    def update(self, **fields):
        if FakeRecorder.fail_on_failed_update and fields.get("status") == config.STATUS_FAILED:
            raise errors.WriteError(errors.HISTORY_WRITE_FAILED, "history table unavailable")
        self.run.update(fields)

    def event(self, stage, event_type, **kwargs):
        self.events.append((stage, event_type, kwargs.get("error_code")))

    def record_events(self, *entries):
        for stage, event_type, fields in entries:
            self.event(stage, event_type, **fields)


def build(provider=None):
    return pipeline_module.MappingExecutionPipeline(
        FakeSpark(), authorization_provider=provider or contracts.UnconfiguredAuthorizationProvider(),
        snapshot_catalog=object(), schema_catalog=object(), dq_catalog=object(),
        type_profile_catalog=object(), package_reader=object())


def attempt(request, number, status, **extra):
    row = {"request_fingerprint": contracts.ExecutionRequest.from_mapping(request).fingerprint(),
           "attempt_no": number, "status": status, "mapping_run_id": f"run-{number}",
           "input_count": 5, "gold_write_count": 4, "quarantine_count": 1}
    row.update(extra)
    return row


class FlowTestCase(unittest.TestCase):
    def setUp(self):
        FakeRecorder.instances = []
        FakeRecorder.fail_on_failed_update = False
        patcher = mock.patch.object(pipeline_module.repository, "RunRecorder", FakeRecorder)
        patcher.start()
        self.addCleanup(patcher.stop)

    def prior(self, rows):
        patcher = mock.patch.object(pipeline_module.repository, "prior_attempts", return_value=rows)
        patcher.start()
        self.addCleanup(patcher.stop)


class RequestIntakeTests(FlowTestCase):
    def test_malformed_requests_are_rejected_before_anything_is_recorded(self):
        self.prior([])
        bad = ("", "not json", "[]", {}, dict(REQUEST, approved=True),
               {k: v for k, v in REQUEST.items() if k != "silver_snapshot_id"},
               dict(REQUEST, dq_run_id=" "))
        for payload in bad:
            with self.subTest(payload=str(payload)[:40]):
                with self.assertRaises(errors.GateError) as caught:
                    build().run(payload, pipeline_run_id="pl-1")
                self.assertEqual(caught.exception.code, errors.REQUEST_INVALID)
        self.assertEqual(FakeRecorder.instances, [], "a rejected request must not create a run record")

    def test_approval_is_never_taken_from_the_request(self):
        with self.assertRaises(errors.GateError) as caught:
            build().run(dict(REQUEST, approved=True, execution_permitted=True), pipeline_run_id="pl-1")
        self.assertEqual(caught.exception.code, errors.REQUEST_INVALID)


class IdempotencyTests(FlowTestCase):
    def test_first_request_is_attempt_one_and_a_failed_attempt_gets_the_next_number(self):
        flow = build()
        request = contracts.ExecutionRequest.from_mapping(REQUEST)
        self.prior([])
        self.assertEqual(flow._prepare_attempt(request), (1, None))
        self.prior([attempt(REQUEST, 1, config.STATUS_FAILED)])
        self.assertEqual(flow._prepare_attempt(request), (2, None))
        self.prior([attempt(REQUEST, 1, config.STATUS_FAILED), attempt(REQUEST, 2, config.STATUS_FAILED)])
        self.assertEqual(flow._prepare_attempt(request), (3, None))

    def test_run_ids_differ_per_attempt_and_are_stable(self):
        self.assertNotEqual(repository.run_id_for("k", 1), repository.run_id_for("k", 2))
        self.assertEqual(repository.run_id_for("k", 1), repository.run_id_for("k", 1))

    def test_a_completed_request_is_returned_not_run_again(self):
        for status in (config.STATUS_SUCCEEDED, config.STATUS_COMPLETED_WITH_QUARANTINE):
            with self.subTest(status=status):
                FakeRecorder.instances = []
                self.prior([attempt(REQUEST, 1, status)])
                result = build().run(REQUEST, pipeline_run_id="pl-2")
                self.assertEqual(result["status"], "ALREADY_COMPLETED")
                self.assertEqual(result["result_status"], status)
                self.assertEqual(result["mapping_run_id"], "run-1")
                self.assertEqual(FakeRecorder.instances, [], "re-sending must not start a second run")

    def test_the_same_key_with_other_content_is_rejected(self):
        self.prior([attempt(dict(REQUEST, mapping_revision="other"), 1, config.STATUS_SUCCEEDED)])
        with self.assertRaises(errors.GateError) as caught:
            build().run(REQUEST, pipeline_run_id="pl-3")
        self.assertEqual(caught.exception.code, errors.IDEMPOTENCY_KEY_CONFLICT)
        self.assertEqual(FakeRecorder.instances, [])

    def test_a_still_running_attempt_is_not_treated_as_complete(self):
        # Known limit: running the same scope concurrently is not prevented by the engine. A RUNNING
        # attempt simply is not "completed", so the caller (backend) must serialise per file and batch.
        self.prior([attempt(REQUEST, 1, config.STATUS_RUNNING)])
        self.assertEqual(build()._prepare_attempt(contracts.ExecutionRequest.from_mapping(REQUEST)), (2, None))


class FailureHandlingTests(FlowTestCase):
    def test_default_and_sql_modes_fail_closed_at_the_approval_gate(self):
        for mode in ("", "SQL"):
            with self.subTest(mode=mode):
                FakeRecorder.instances = []
                self.prior([])
                provider = contracts.build_authorization_provider(mode, sql_provider=None)
                with self.assertRaises(errors.GateError) as caught:
                    build(provider).run(REQUEST, pipeline_run_id="pl-4")
                self.assertEqual(caught.exception.code, errors.AUTHORIZATION_UNAVAILABLE)
                run = FakeRecorder.instances[0].run
                self.assertEqual(run["status"], config.STATUS_FAILED)
                self.assertEqual(run["error_code"], errors.AUTHORIZATION_UNAVAILABLE)
                self.assertEqual(run["failure_stage"], config.STAGE_GATE)
                self.assertEqual(run["pipeline_run_id"], "pl-4")

    def test_a_failed_gold_write_is_recorded_and_re_raised_never_returned_as_success(self):
        self.prior([])
        flow = build()
        failure = errors.WriteError(errors.GOLD_WRITE_FAILED, "RuntimeError while writing T",
                                    stage=config.STAGE_GOLD_WRITE)
        with mock.patch.object(flow, "_execute", side_effect=failure):
            with self.assertRaises(errors.WriteError) as caught:
                flow.run(REQUEST, pipeline_run_id="pl-5")
        self.assertEqual(caught.exception.code, errors.GOLD_WRITE_FAILED)
        run = FakeRecorder.instances[0].run
        self.assertEqual((run["status"], run["error_code"], run["failure_stage"]),
                         (config.STATUS_FAILED, errors.GOLD_WRITE_FAILED, config.STAGE_GOLD_WRITE))

    def test_unexpected_errors_never_leak_their_message(self):
        self.prior([])
        flow = build()
        with mock.patch.object(flow, "_execute", side_effect=RuntimeError("customer 123-45 secret value")):
            with self.assertRaises(errors.WriteError) as caught:
                flow.run(REQUEST, pipeline_run_id="pl-6")
        self.assertEqual(caught.exception.code, errors.UNEXPECTED_ERROR)
        recorded = FakeRecorder.instances[0].run
        self.assertEqual(recorded["error_detail"], "RuntimeError")
        self.assertNotIn("secret", str(caught.exception) + str(recorded))

    def test_a_history_write_failure_does_not_hide_the_original_error(self):
        self.prior([])
        FakeRecorder.fail_on_failed_update = True
        with self.assertRaises(errors.GateError) as caught:
            build().run(REQUEST, pipeline_run_id="pl-7")
        self.assertEqual(caught.exception.code, errors.AUTHORIZATION_UNAVAILABLE)

    def test_spark_conf_is_restored_after_a_failure(self):
        self.prior([])
        flow = build()
        flow._spark.conf.set("spark.sql.ansi.enabled", "false")
        with self.assertRaises(errors.GateError):
            flow.run(REQUEST, pipeline_run_id="pl-8")
        self.assertEqual(flow._spark.conf.values.get("spark.sql.ansi.enabled"), "false")


class GoldRetryApprovalTests(unittest.TestCase):
    def test_retry_cannot_recover_gold_or_report_success_without_current_approval(self):
        flow = gold_load.GoldLoadPipeline(FakeSpark(),
                                         authorization_provider=contracts.UnconfiguredAuthorizationProvider(),
                                         package_reader=object())
        for previous in ({"status": config.STATUS_FAILED,
                          "details_json": json.dumps({"rollback": config.ROLLBACK_PENDING})},
                         {"status": config.STATUS_GOLD_LOADED}):
            with (self.subTest(status=previous["status"]),
                  mock.patch.object(flow, "_select_run", return_value={}),
                  mock.patch.object(repository, "prior_gold_loads", return_value=[previous]),
                  mock.patch.object(flow, "_recover") as recover):
                with self.assertRaises(errors.GateError) as caught:
                    flow.run(REQUEST, "mapping-run-1")
                self.assertEqual(caught.exception.code, errors.AUTHORIZATION_UNAVAILABLE)
                recover.assert_not_called()

    def test_gold_retry_reuses_the_completed_load_only_for_the_approved_package(self):
        provider = contracts.DevFixtureAuthorizationProvider(
            environment="local", package_uri="fixture.json", package_sha256="approved")
        flow = gold_load.GoldLoadPipeline(FakeSpark(), authorization_provider=provider, package_reader=object())
        previous = {"status": config.STATUS_GOLD_LOADED, "attempt_no": 1, "gold_load_run_id": "gold-1",
                    "candidate_count": 2, "gold_write_count": 2}
        with (mock.patch.object(repository, "prior_gold_loads", return_value=[previous]),
              mock.patch.object(flow, "_select_run", return_value={"package_sha256": "stale"}),
              mock.patch.object(flow, "_recover") as recover,
              mock.patch.object(flow, "_execute") as execute):
            with self.assertRaises(errors.GateError) as caught:
                flow.run(REQUEST, "mapping-run-1")
            self.assertEqual(caught.exception.code, errors.RELEASE_REFERENCE_MISMATCH)
            with (mock.patch.object(flow, "_select_run", return_value={"package_sha256": "approved"}),
                  mock.patch.object(flow, "_load_plan") as load_plan):
                result = flow.run(REQUEST, "mapping-run-1")
            self.assertEqual((result["status"], result["gold_load_run_id"], result["gold_write_count"]),
                             ("ALREADY_LOADED", "gold-1", 2))
            load_plan.assert_called_once()
            recover.assert_not_called()
            execute.assert_not_called()


class WriteGuardTests(unittest.TestCase):
    def guard(self, fn):
        recorder = FakeRecorder(None, {"x": 1})
        engine = engine_module.TransformationEngine.__new__(engine_module.TransformationEngine)
        engine._rec = recorder
        return engine, recorder, fn

    def test_a_gold_write_error_stops_the_target_with_a_value_free_message(self):
        def boom():
            raise ValueError("row 7 had secret value")
        engine, recorder, fn = self.guard(boom)
        with self.assertRaises(errors.WriteError) as caught:
            engine._guarded(config.STAGE_GOLD_WRITE, errors.GOLD_WRITE_FAILED, "TARGET_A", fn)
        self.assertEqual(caught.exception.code, errors.GOLD_WRITE_FAILED)
        self.assertNotIn("secret", str(caught.exception))
        self.assertEqual([(s, e) for s, e, _ in recorder.events],
                         [(config.STAGE_GOLD_WRITE, config.EVENT_STARTED),
                          (config.STAGE_GOLD_WRITE, config.EVENT_FAILED)])

    def test_a_successful_write_is_recorded_as_succeeded(self):
        engine, recorder, fn = self.guard(lambda: None)
        engine._guarded(config.STAGE_GOLD_WRITE, errors.GOLD_WRITE_FAILED, "TARGET_A", fn)
        self.assertEqual(recorder.events[-1][:2], (config.STAGE_GOLD_WRITE, config.EVENT_SUCCEEDED))

    def test_an_engine_error_keeps_its_own_code(self):
        def stop():
            raise errors.WriteError(errors.QUARANTINE_WRITE_FAILED, "x", stage=config.STAGE_QUARANTINE_WRITE)
        engine, recorder, fn = self.guard(stop)
        with self.assertRaises(errors.WriteError) as caught:
            engine._guarded(config.STAGE_QUARANTINE_WRITE, errors.GOLD_WRITE_FAILED, "TARGET_A", fn)
        self.assertEqual(caught.exception.code, errors.QUARANTINE_WRITE_FAILED)



class SingleNotebookExecutionTests(unittest.TestCase):
    def _run(self, preparation, prepared=None, preparation_rejected=False):
        from data_pipeline.mapping_run import notebook_bridge as bridge
        from contextlib import ExitStack

        dispatch = "40000000-0000-4000-8000-000000000001"
        silver = {"snapshot": "synthetic"}
        claimed = {"dispatchId": dispatch, "request": REQUEST, "silver": silver,
                   "customerId": "synthetic", "typeProfileSha256": "synthetic"}
        if preparation:
            claimed["preparation"] = {"releaseId": REQUEST["mapping_release_id"],
                                      "request": REQUEST, "silver": silver, "delivery": {}}
        client = mock.Mock()
        events = []

        def call(action, body=None):
            events.append(action)
            if action == "claim":
                return claimed
            if action == "preparation":
                self.assertEqual(body["dispatchId"], dispatch)
                self.assertEqual(body["claimId"], client.call.call_args_list[0].args[1]["claimId"])
                if preparation_rejected:
                    raise errors.GateError(errors.AUTHORIZATION_UNAVAILABLE, "synthetic rejection", stage=config.STAGE_GATE)
            return None

        client.call.side_effect = call
        with ExitStack() as stack:
            stack.enter_context(mock.patch.dict("os.environ", {"MAPS_EXECUTION_ONELAKE_ROOT": "synthetic"}))
            stack.enter_context(mock.patch.object(bridge, "notebook_client", return_value=client))
            prepare = stack.enter_context(mock.patch.object(bridge, "_prepare_payload", return_value=prepared))
            stack.enter_context(mock.patch.object(bridge, "PinnedSilverCatalog"))
            stack.enter_context(mock.patch.object(bridge, "FabricTypeProfileCatalog"))
            stack.enter_context(mock.patch.object(bridge, "BackendSqlAuthorizationProvider"))
            stack.enter_context(mock.patch.object(bridge, "build_authorization_provider"))
            pipeline = stack.enter_context(mock.patch.object(bridge, "MappingExecutionPipeline"))
            def execute(*args, **kwargs):
                events.append("execute")
                return {"status": "CANDIDATE_READY", "mapping_run_id": "synthetic"}
            pipeline.return_value.run.side_effect = execute
            kwargs = dict(request_json=json.dumps(REQUEST), authorization_mode="SQL", pipeline_run_id="synthetic")
            if preparation_rejected or (prepared and "blockers" in prepared):
                with self.assertRaises(errors.GateError):
                    bridge.run_job(mock.Mock(), mock.Mock(), **kwargs)
                pipeline.return_value.run.assert_not_called()
                self.assertEqual(client.call.call_args.args[1]["status"], "FAILED")
            else:
                result = bridge.run_job(mock.Mock(), mock.Mock(), **kwargs)
                self.assertEqual(result["status"], "CANDIDATE_READY")
                pipeline.return_value.run.assert_called_once()
            self.assertEqual(prepare.call_count, int(preparation))
        return events

    def test_deferred_preparation_and_mapping_share_one_claim(self):
        events = self._run(True, {"packageText": "synthetic", "packageSha256": "synthetic"})
        self.assertEqual(events, ["claim", "preparation", "execute", "completion"])

    def test_preparation_blockers_never_run_mapping(self):
        events = self._run(True, {"blockers": ["synthetic_blocker"]})
        self.assertEqual(events, ["claim", "preparation", "completion"])

    def test_rejected_preparation_acknowledgement_never_runs_mapping(self):
        events = self._run(True, {"packageText": "synthetic", "packageSha256": "synthetic"}, preparation_rejected=True)
        self.assertEqual(events, ["claim", "preparation", "completion"])

    def test_legacy_prepared_release_does_not_prepare_again(self):
        self.assertEqual(self._run(False), ["claim", "execute", "completion"])


if __name__ == "__main__":
    unittest.main()
