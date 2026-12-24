"""Exercise the Stage 13 boundary with synthetic delivery and authorization fixtures."""
import copy
import json
import sys
import types
import unittest
from dataclasses import asdict, replace
from importlib import import_module
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import test_column_mapping_delivery as fixtures
from data_pipeline.mapping_run import mapping_config as config
from data_pipeline.mapping_run import mapping_errors as errors
from data_pipeline.mapping_run.backend_authorization import BackendSqlAuthorizationProvider
from data_pipeline.mapping_run.column_mapping_delivery import DeliveryError
from data_pipeline.mapping_run.execution_intake import prepare_release
from data_pipeline.mapping_run.mapping_contracts import ExecutionRequest, ReleaseAuthorization, SilverSnapshot

CUSTOMER = "10000000-0000-4000-8000-000000000001"
BATCH = "20000000-0000-4000-8000-000000000001"
RELEASE = "30000000-0000-4000-8000-000000000001"
CLAIM = "40000000-0000-4000-8000-000000000001"
DISPATCH = "50000000-0000-4000-8000-000000000001"
ROOT = (f"abfss://{CUSTOMER}@onelake.dfs.fabric.microsoft.com/{BATCH}/Files/pipeline")
HASH = "9" * 64
COLUMNS = ["SOURCE", config.RECORD_ID_COLUMN, config.FILE_ID_COLUMN, config.BATCH_ID_COLUMN]


class PipelineContractTests(unittest.TestCase):
    def setUp(self):
        # Stub Spark/Delta imports only; the request parser and bridge remain real.
        spark = types.ModuleType("pyspark")
        spark.StorageLevel = Mock()
        sql = types.ModuleType("pyspark.sql")
        sql.Window = Mock()
        sql.functions = Mock()
        repo = types.ModuleType("data_pipeline.mapping_run.mapping_repository")
        with patch.dict(sys.modules, {"pyspark": spark, "pyspark.sql": sql, repo.__name__: repo}):
            self.bridge = import_module("data_pipeline.mapping_run.notebook_bridge")

    def payload(self):
        return dict(file_id="file-1", batch_id=BATCH, silver_snapshot_id="snapshot-1",
                    source_schema_id="schema-1", source_schema_sha256=HASH, dq_run_id="dq-1",
                    dq_rule_revision="rules-1", mapping_release_id=RELEASE, mapping_revision=HASH,
                    target_model_id="target-1", target_model_revision=HASH, idempotency_key=RELEASE)

    def test_request_json_preserves_the_engine_contract_and_rejects_duplicate_fields(self):
        parse_request_json = self.bridge.parse_request_json
        payload = self.payload()
        self.assertEqual(parse_request_json(json.dumps(payload)), payload)
        for text in (json.dumps(dict(payload, approved="true")),
                     json.dumps(payload)[:-1] + ',"file_id":"other"}', "[]", "not json"):
            with self.subTest(text=text):
                with self.assertRaises(errors.GateError):
                    parse_request_json(text)

    def test_unconfigured_and_fixture_modes_fail_before_engine_entry(self):
        bridge = self.bridge
        with patch.dict(bridge.os.environ, {}, clear=True), patch.object(bridge, "MappingExecutionPipeline") as engine:
            for mode in ("", "DEV_FIXTURE", "unknown"):
                with self.subTest(mode=mode):
                    with self.assertRaises(errors.GateError):
                        bridge.run_job(None, None, request_json=json.dumps(self.payload()),
                                       authorization_mode=mode, pipeline_run_id="test-run")
            engine.assert_not_called()

    def test_claim_uses_exact_request_and_blocks_mismatched_authority_response(self):
        bridge = self.bridge
        payload = self.payload()
        client = Mock()
        client.call.side_effect = [
            {"dispatchId": DISPATCH, "request": dict(payload, file_id="other")}, None,
        ]
        with (patch.dict(bridge.os.environ, {"MAPS_EXECUTION_ONELAKE_ROOT": ROOT}),
              patch.object(bridge, "notebook_client", return_value=client),
              patch.object(bridge, "MappingExecutionPipeline") as engine):
            with self.assertRaises(DeliveryError):
                bridge.run_job(None, None, request_json=json.dumps(payload), authorization_mode="SQL",
                               pipeline_run_id="test-run")
            engine.assert_not_called()
        claim = client.call.call_args_list[0].args
        self.assertEqual(claim[0], "claim")
        self.assertEqual(claim[1]["request"], payload)
        self.assertNotIn("dispatchId", claim[1])
        completion = client.call.call_args_list[1].args
        self.assertEqual(completion[0], "completion")
        self.assertEqual(completion[1]["dispatchId"], DISPATCH)
        self.assertEqual(completion[1]["status"], "FAILED")

    def test_mapping_completion_reports_the_run_id_the_gold_load_needs(self):
        bridge, payload = self.bridge, self.payload()
        for result, reported in (
            ({"status": "CANDIDATE_READY", "mapping_run_id": "run-1"}, "CANDIDATE_READY"),
            ({"status": "ALREADY_COMPLETED", "result_status": "CANDIDATE_READY", "mapping_run_id": "run-1"},
             "CANDIDATE_READY"),
        ):
            with self.subTest(result=result):
                client = Mock()
                client.call.side_effect = [{"dispatchId": DISPATCH, "request": payload, "silver": {},
                                            "customerId": CUSTOMER, "typeProfileSha256": HASH}, None]
                with (patch.dict(bridge.os.environ, {"MAPS_EXECUTION_ONELAKE_ROOT": ROOT}),
                      patch.object(bridge, "notebook_client", return_value=client),
                      patch.object(bridge, "PinnedSilverCatalog"),
                      patch.object(bridge, "FabricTypeProfileCatalog"),
                      patch.object(bridge, "MappingExecutionPipeline") as engine):
                    engine.return_value.run.return_value = result
                    bridge.run_job(None, None, request_json=json.dumps(payload), authorization_mode="SQL",
                                   pipeline_run_id="test-run")
                action, body = client.call.call_args.args
                self.assertEqual(action, "completion")
                self.assertEqual((body["status"], body["mappingRunId"]), (reported, "run-1"))

    def gold(self, claimed, *, result=None, run_id=DISPATCH):
        """Run the Gold load bridge with a fake backend and loader; returns (backend, loader class)."""
        bridge, client = self.bridge, Mock()
        client.call.side_effect = [claimed, None]
        with (patch.dict(bridge.os.environ, {"MAPS_EXECUTION_ONELAKE_ROOT": ROOT}),
              patch.object(bridge, "notebook_client", return_value=client),
              patch.object(bridge, "GoldLoadPipeline") as loader):
            loader.return_value.run.return_value = result
            self.gold_result = bridge.run_gold_load_job(
                None, None, request_json=json.dumps(self.payload()), mapping_run_id=run_id,
                authorization_mode="SQL", pipeline_run_id="test-run")
        return client, loader

    def test_gold_load_uses_its_own_backend_actions_for_the_named_run(self):
        claimed = {"dispatchId": DISPATCH, "request": self.payload(), "mappingRunId": DISPATCH,
                   "customerId": CUSTOMER}
        for result, reported in (({"status": "GOLD_LOADED"}, "GOLD_LOADED"),
                                 ({"status": "ALREADY_LOADED", "result_status": "NOTHING_TO_LOAD"},
                                  "NOTHING_TO_LOAD")):
            with self.subTest(result=result):
                client, loader = self.gold(claimed, result=result)
                claim, completion = [c.args for c in client.call.call_args_list]
                self.assertEqual(claim[0], "gold-load/claim")
                self.assertEqual(claim[1]["mappingRunId"], DISPATCH)
                self.assertEqual(completion[0], "gold-load/completion")
                self.assertEqual((completion[1]["status"], completion[1]["mappingRunId"]), (reported, DISPATCH))
                self.assertEqual(loader.return_value.run.call_args.args[1], DISPATCH)
                # Target_Export is given the claim's customer and the request's batch.
                self.assertEqual(self.gold_result, dict(result, customer_id=CUSTOMER,
                                                        batch_id=self.payload()["batch_id"]))
                provider = loader.call_args.kwargs["authorization_provider"]
                self.assertEqual((provider._action, provider._identity["mappingRunId"]),
                                 ("gold-load/authorization", DISPATCH))

    # 2026-12-21(월) [로컬 worker가 같은 적재 절차를 쓰는지 확인하려고] 로컬 읽기 객체와 로컬 승인 경로를 쓰는 적재 테스트 추가
    def test_local_gold_load_reads_the_package_locally_with_the_same_backend_actions(self):
        claimed = {"dispatchId": DISPATCH, "request": self.payload(), "mappingRunId": DISPATCH, "customerId": CUSTOMER}
        client, reader = Mock(), Mock()
        client.call.side_effect = [claimed, None]
        LOCAL_URI = "file:///data/ai-results/delivery"
        with patch.object(self.bridge, "GoldLoadPipeline") as loader:
            loader.return_value.run.return_value = {"status": "GOLD_LOADED"}
            result = self.bridge.run_authorized_gold_load(
                None, client, LOCAL_URI, self.payload(), DISPATCH,
                pipeline_run_id="test-run", local_reader=reader)
        self.assertEqual([c.args[0] for c in client.call.call_args_list], ["gold-load/claim", "gold-load/completion"])
        self.assertIs(loader.call_args.kwargs["package_reader"], reader)
        self.assertEqual(loader.call_args.kwargs["authorization_provider"]._root, LOCAL_URI)
        self.assertEqual(result["customer_id"], CUSTOMER)

    def test_gold_load_rejects_a_claim_for_another_run_and_unidentified_input(self):
        claimed = {"dispatchId": DISPATCH, "request": self.payload(), "mappingRunId": CLAIM, "customerId": CUSTOMER}
        with self.assertRaises(DeliveryError):
            self.gold(claimed)
        for run_id in ("", "latest"):
            with self.subTest(run_id=run_id):
                with self.assertRaises(errors.GateError):
                    self.gold(claimed, run_id=run_id)
        with patch.dict(self.bridge.os.environ, {}, clear=True):
            for mode in ("", "SQL_PREPARE", "DEV_FIXTURE"):
                with self.subTest(mode=mode):
                    with self.assertRaises(errors.GateError):
                        self.bridge.run_gold_load_job(
                            None, None, request_json=json.dumps(self.payload()), mapping_run_id=DISPATCH,
                            authorization_mode=mode, pipeline_run_id="test-run")


class PreparationTests(unittest.TestCase):
    def setUp(self):
        self.delivery = fixtures.ColumnMappingDeliveryTests("setUp")
        self.delivery.setUp()
        self.delivery.mapping["source"]["typeProfileSha256"] = HASH
        self.delivery.target["mappingSource"]["typeProfileSha256"] = HASH
        self.delivery.target["tables"][0]["keyPolicy"] = {
            "strategy": "FROM_SOURCE", "onDuplicateInBatch": "QUARANTINE_ALL",
        }

    def payload(self):
        fixture = self.delivery
        receipt_key, mapping_key, target_key = fixture.scope.object_keys()
        self.objects = dict(zip((receipt_key, mapping_key, target_key), fixture.documents()))
        return {
            "releaseId": RELEASE,
            "request": dict(file_id="file-1", batch_id="batch-1", silver_snapshot_id="silver-1",
                            source_schema_id="schema-1", source_schema_sha256="b" * 64, dq_run_id="dq-1",
                            dq_rule_revision="rules-1", mapping_release_id=RELEASE, mapping_revision="a" * 64,
                            target_model_id="decision-1", target_model_revision="d" * 64, idempotency_key=RELEASE),
            "delivery": dict(customerId="customer-1", batchId="batch-1", fileId="file-1", targetVersion="t-1",
                             targetDecisionId="decision-1", mappingRevision="a" * 64, sourceSchemaId="schema-1",
                             sourceSchemaSha256="b" * 64, targetFingerprint="d" * 64, structureFingerprint="c" * 64,
                             mappingResultVersion="result-1", mappingResultFingerprint="e" * 64, typeProfileSha256=HASH,
                             columnMappingReceiptObjectKey=receipt_key, columnMappingObjectKey=mapping_key,
                             targetModelObjectKey=target_key, targetModelSha256=fixtures.digest(self.objects[target_key]),
                             columnMappingReceiptSha256=fixtures.digest(self.objects[receipt_key]),
                             columnMappingSha256=fixtures.digest(self.objects[mapping_key])),
        }

    def read(self, key):
        try:
            return self.objects[key]
        except KeyError:
            raise DeliveryError("delivery_object_unreadable") from None

    def test_verified_delivery_builds_the_existing_identity_plan_with_issued_release(self):
        result = prepare_release(self.payload(), self.read, HASH, COLUMNS)
        self.assertIn('"op":"identity"', result["packageText"])
        self.assertIn(RELEASE, result["packageText"])
        self.assertEqual(result["packageSha256"], fixtures.digest(result["packageText"].encode("utf-8")))

    def test_trusted_fingerprint_version_and_scope_are_independent_of_digest(self):
        original = self.payload()
        for key, value, code in (
            ("batchId", "another-batch", "delivery_object_key_mismatch"),
            ("customerId", "another-customer", "delivery_object_key_mismatch"),
            ("mappingResultVersion", "result-2", "mapping_result_version_mismatch"),
            ("mappingResultFingerprint", "a" * 64, "mapping_result_fingerprint_mismatch"),
            ("typeProfileSha256", "a" * 64, "type_profile_mismatch"),
        ):
            with self.subTest(field=key):
                payload = copy.deepcopy(original)
                payload["delivery"][key] = value
                with self.assertRaisesRegex(DeliveryError, code):
                    prepare_release(payload, self.read, HASH, COLUMNS)

    def test_missing_and_corrupted_objects_fail(self):
        for field, error in (
            ("columnMappingReceiptObjectKey", "receipt_object_sha256_mismatch"),
            ("columnMappingObjectKey", "mapping_object_sha256_mismatch"),
            ("targetModelObjectKey", "target_object_sha256_mismatch"),
        ):
            with self.subTest(field=field):
                payload = self.payload()
                key = payload["delivery"][field]
                self.objects[key] += b" "
                with self.assertRaisesRegex(DeliveryError, error):
                    prepare_release(payload, self.read, HASH, COLUMNS)
                del self.objects[key]
                with self.assertRaisesRegex(DeliveryError, "delivery_object_unreadable"):
                    prepare_release(payload, self.read, HASH, COLUMNS)

    def test_unresolved_and_required_target_unmapped_block_package(self):
        transform = self.delivery.mapping["mappings"][0]["transform"]
        transform.update(operation=None, argumentState="unresolved", reasonCode="transform_arguments_unresolved")
        result = prepare_release(self.payload(), self.read, HASH, COLUMNS)
        self.assertEqual(result, {"blockers": ["REQUIRED_TARGET_UNMAPPED", "TRANSFORM_ARGUMENTS_UNRESOLVED"]})

    def test_unsupported_operator_cannot_be_replaced_by_identity(self):
        self.delivery.mapping["mappings"][0]["transform"]["operation"] = "constant"
        with self.assertRaisesRegex(DeliveryError, "transform_operation_invalid"):
            prepare_release(self.payload(), self.read, HASH, COLUMNS)


class ProviderTests(unittest.TestCase):
    def setUp(self):
        self.request = ExecutionRequest("file-1", BATCH, "silver-1", "schema-1", HASH, "dq-1", "rules-1", RELEASE,
                                        HASH, "decision-1", HASH, RELEASE)
        self.client = Mock()
        self.verify = Mock()
        self.provider = BackendSqlAuthorizationProvider(
            self.client, dispatch_id=DISPATCH, claim_id=CLAIM, root=ROOT, customer_id=CUSTOMER,
            check_current=self.verify)
        self.authorization = ReleaseAuthorization(
            CLAIM, RELEASE, HASH, "decision-1", HASH, "APPROVED", "APPROVED", "ACTIVE", True, "file-1", BATCH,
            "schema-1", HASH, True, True, f"{ROOT}/customers/{CUSTOMER}/projects/{BATCH}/mapping_release/{RELEASE}/{HASH}.json",
            HASH)

    def test_reads_approval_fresh_on_each_query_and_blocks_revocation(self):
        self.client.call.side_effect = [asdict(self.authorization), asdict(replace(self.authorization, release_status="REVOKED"))]
        self.assertEqual(self.provider.get_release_authorization(self.request), self.authorization)
        with self.assertRaises(errors.GateError) as failure:
            self.provider.get_release_authorization(self.request)
        self.assertEqual(failure.exception.code, errors.MAPPING_REVOKED)
        self.assertEqual(self.client.call.call_count, 2)
        query = self.client.call.call_args.args[1]
        self.assertEqual(query["dispatchId"], DISPATCH)
        self.assertEqual(query["claimId"], CLAIM)
        self.assertNotIn("source_schema_revision", query["request"])
        self.assertEqual(self.verify.call_count, 2)

    def test_missing_failed_inactive_or_out_of_scope_approval_blocks(self):
        for values, code in (
            (None, errors.AUTHORIZATION_UNAVAILABLE),
            ({"execution_permitted": "true"}, errors.AUTHORIZATION_UNAVAILABLE),
            ({"mapping_status": "REVIEWED"}, errors.MAPPING_NOT_APPROVED),
            ({"target_model_status": "REVOKED"}, errors.TARGET_MODEL_REVOKED),
            ({"release_status": "PREPARED"}, errors.RELEASE_NOT_ACTIVE),
            ({"required_target_set_confirmed": False}, errors.REQUIRED_TARGET_SET_UNCONFIRMED),
            ({"mapping_revision": "a" * 64}, errors.AUTHORIZATION_REFERENCE_MISMATCH),
            ({"package_uri": "https://example.invalid/forged.json"}, errors.AUTHORIZATION_REFERENCE_MISMATCH),
        ):
            with self.subTest(values=values):
                self.client.call.return_value = None if values is None else {**asdict(self.authorization), **values}
                with self.assertRaises(errors.GateError) as failure:
                    self.provider.get_release_authorization(self.request)
                self.assertEqual(failure.exception.code, code)

        self.client.call.side_effect = errors.GateError(errors.AUTHORIZATION_UNAVAILABLE, "mock unavailable")
        with self.assertRaises(errors.GateError) as failure:
            self.provider.get_release_authorization(self.request)
        self.assertEqual(failure.exception.code, errors.AUTHORIZATION_UNAVAILABLE)
        self.assertEqual(self.verify.call_count, 9)


class RunControlTests(unittest.TestCase):
    def setUp(self):
        # Stub only the unavailable Spark/Delta boundaries; exercise the production control methods.
        spark = types.ModuleType("pyspark")
        spark.StorageLevel = Mock()
        sql = types.ModuleType("pyspark.sql")
        sql.Window = Mock()
        sql.functions = Mock()
        prefix = "data_pipeline.mapping_run"
        repo = types.ModuleType(f"{prefix}.mapping_repository")
        self.spark = MagicMock()
        self.frame = MagicMock()
        self.blocking = MagicMock()
        with patch.dict(sys.modules, {"pyspark": spark, "pyspark.sql": sql, repo.__name__: repo}):
            self.engine = import_module(f"{prefix}.mapping_engine")
            self.pipeline = import_module(f"{prefix}.mapping_pipeline")

    def test_revocation_and_unavailability_block_subsequent_candidate_writes(self):
        # A completed first write survives; the failing check prevents the second write.
        for error in (errors.MAPPING_REVOKED, errors.AUTHORIZATION_UNAVAILABLE):
            with self.subTest(error=error):
                journal = Mock()
                written = []
                request = object()
                original = Mock()
                control = object.__new__(self.pipeline.MappingExecutionPipeline)
                control._fetch_authorization = Mock(side_effect=[original, errors.GateError(error, "test")])
                context = dict.fromkeys(("mapping_run_id", "idempotency_key", "file_id", "batch_id",
                                         "silver_snapshot_id"), "x")
                engine = self.engine.TransformationEngine(self.spark, context, journal,
                    lambda: control._recheck(request, original))
                table = types.SimpleNamespace(name="first_target", mappings=[], columns=[], pk=("id",))
                engine._plan = Mock()
                functions = MagicMock()
                functions.size.return_value.__gt__.return_value = MagicMock()
                # The engine may already be imported with real pyspark by another test module.
                with patch.object(self.engine, "F", functions), patch.object(
                        self.pipeline.gates, "check_authorization"), patch.object(
                        self.engine.repository, "ensure_table", create=True), patch.object(
                        self.engine.repository, "insert_missing", create=True,
                        side_effect=lambda spark, frame, target, keys, *, scope: written.append((target, scope))):
                    engine._write_candidate(self.frame, table, self.blocking, self.engine.TargetResult(
                        table="first_target", input_count=1, candidate_count=1))
                    table.name = "second_target"
                    with self.assertRaises(errors.WriteError) as failure:
                        engine._write_candidate(self.frame, table, self.blocking, self.engine.TargetResult(
                            table="second_target", input_count=1, candidate_count=1))
                self.assertEqual(failure.exception.code, errors.AUTHORIZATION_CHANGED_DURING_RUN)
                self.assertEqual(written, [(config.gold_candidate_table_identifier("first_target"),
                                            {"mapping_run_id": "x", "target_table": "first_target"})])

    def test_idempotency_key_cannot_be_reused_for_different_evidence(self):
        control = object.__new__(self.pipeline.MappingExecutionPipeline)
        control._spark = self.spark
        request = ExecutionRequest("file-1", BATCH, "silver-1", "schema-1", HASH, "dq-1", "rules-1", RELEASE,
                                   HASH, "decision-1", HASH, RELEASE)
        prior = {"request_fingerprint": request.fingerprint(), "attempt_no": 1, "status": "SUCCEEDED"}
        with patch.object(self.pipeline.repository, "prior_attempts", create=True, return_value=[prior]):
            self.assertEqual(control._prepare_attempt(request), (1, prior))
            with self.assertRaises(errors.GateError) as failure:
                control._prepare_attempt(replace(request, silver_snapshot_id="different"))
        self.assertEqual(failure.exception.code, errors.IDEMPOTENCY_KEY_CONFLICT)


class PinnedSilverTests(unittest.TestCase):
    def setUp(self):
        from importlib import import_module

        try:
            self.binding = import_module("data_pipeline.mapping_run.silver_binding")
        except ModuleNotFoundError as exc:
            if exc.name != "pyspark":
                raise
            spark_sql = types.ModuleType("pyspark.sql")
            spark_sql.functions = Mock()
            with patch.dict(sys.modules, {"pyspark": types.ModuleType("pyspark"), "pyspark.sql": spark_sql}):
                self.binding = import_module("data_pipeline.mapping_run.silver_binding")
        self.request = ExecutionRequest("file-1", BATCH, "silver-1", "schema-1", HASH, "dq-1", "rules-1", RELEASE,
                                        HASH, "decision-1", HASH, RELEASE)
        table = config.silver_table_identifier("file-1")
        self.snapshot = SilverSnapshot("PUBLISHED", "silver-1", "file-1", BATCH, table, "dq-1", "schema-1", HASH,
                                       2, 3, "COMPLETED")
        self.pin = dict(fileId="file-1", batchId=BATCH, silverSnapshotId="silver-1", sourceSchemaId="schema-1",
                        sourceSchemaSha256=HASH, dqRunId="dq-1", dqRuleRevision="rules-1", silverTable=table,
                        silverDeltaVersion=2, loadedRowCount=3, candidateRowCount=3, silverLoadRunId="load-1",
                        silverAttemptNo=1, dqAttemptNo=1)
        self.load = dict(silver_load_run_id="load-1", silver_snapshot_id="silver-1", attempt_no=1,
                         run_status="SUCCEEDED", copy_status="COMPLETED", loaded_row_count=3,
                         candidate_row_count=3, completed_at=1)
        self.dq = dict(dq_run_id="dq-1", attempt_no=1, rule_set_version="rules-1", schema_id="schema-1",
                       run_status="SUCCEEDED", publish_status="CANDIDATE_PUBLISHED", completed_at=1)
        self.catalog = self.binding.PinnedSilverCatalog(Mock(), self.request, self.pin)

    def read(self, snapshot, load, dq):
        with patch.object(self.binding.FabricSilverSnapshotCatalog, "get_snapshot", return_value=snapshot), \
                patch.object(self.binding, "latest_scoped_attempt", side_effect=[load, dq]):
            return self.catalog.get_snapshot("file-1", BATCH, "silver-1")

    def test_latest_attempts_must_match_the_exact_snapshot(self):
        self.assertEqual(self.read(self.snapshot, self.load, self.dq), self.snapshot)
        for snapshot, load, dq, code in (
            (None, self.load, self.dq, errors.SILVER_NOT_PUBLISHED),
            (replace(self.snapshot, delta_version=None), self.load, self.dq, errors.SILVER_SNAPSHOT_MISMATCH),
            (replace(self.snapshot, delta_version=7), self.load, self.dq, errors.SILVER_SNAPSHOT_MISMATCH),
            (self.snapshot, dict(self.load, run_status="FAILED", attempt_no=2), self.dq, errors.SILVER_SNAPSHOT_MISMATCH),
            (self.snapshot, self.load, dict(self.dq, run_status="FAILED", attempt_no=2), errors.DQ_VERSION_MISMATCH),
            (self.snapshot, self.load, dict(self.dq, rule_set_version="rules-2"), errors.DQ_VERSION_MISMATCH),
        ):
            with self.subTest(code=code, load=load, dq=dq):
                with self.assertRaises(errors.GateError) as failure:
                    self.read(snapshot, load, dq)
                self.assertEqual(failure.exception.code, code)
