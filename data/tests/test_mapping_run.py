"""mapping_run 계약 테스트: 요청, 승인 provider, 게이트, 계획 검증, registry.

Spark 없이 실행되는 순수 로직만 검증한다. Spark/Delta에 의존하는 모듈(engine, repository,
pipeline, catalog)은 import 가능 여부만 확인하며, 실제 변환·MERGE·시간 여행은 Fabric에서
검증되지 않았다.
"""

import copy
import hashlib
import json
import os
import sys
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from data_pipeline.mapping_run import (  # noqa: E402
    mapping_config as config, mapping_contracts as contracts, mapping_errors as errors,
    mapping_gates as gates, mapping_plan as planning, mapping_registry as registry,
)

REQUEST = {
    "file_id": "in-001", "batch_id": "batch-001", "silver_snapshot_id": "snap-1",
    "source_schema_id": "schema-001", "source_schema_sha256": "hash-1",
    "dq_run_id": "dq-001", "dq_rule_revision": "dq-r4",
    "mapping_release_id": "release-001", "mapping_revision": "mapping-r2",
    "target_model_id": "tm-001", "target_model_revision": "target-r3",
    "idempotency_key": "key-1",
}
SILVER_COLUMNS = [
    "__maps_meta_file_id", "__maps_meta_batch_id", "__maps_meta_record_id", "__maps_dq_run_id",
    "cust_no", "recv_no", "recv_at", "name",
]


def request():
    return contracts.ExecutionRequest.from_mapping(dict(REQUEST))


def make_package():
    return {
        "package_type": "mapping_release_package", "plan_schema_version": "1.0",
        "mapping_release_id": "release-001", "mapping_revision": "mapping-r2",
        "engine": {"min_engine_version": "0.1.0", "transform_registry_version": config.TRANSFORM_REGISTRY_VERSION},
        "target_model": {
            "target_model_id": "tm-001", "revision": "target-r3",
            "tables": [
                {"name": "customer",
                 "key_policy": {"strategy": "FROM_SOURCE", "on_duplicate_in_batch": "QUARANTINE_ALL"},
                 "columns": [{"name": "customer_id", "type": "STRING", "nullable": False, "key_role": "PK"},
                             {"name": "customer_name", "type": "STRING", "nullable": True}]},
                {"name": "interaction",
                 "key_policy": {"strategy": "FROM_SOURCE", "on_duplicate_in_batch": "QUARANTINE_ALL"},
                 "columns": [{"name": "interaction_id", "type": "STRING", "nullable": False, "key_role": "PK"},
                             {"name": "customer_id", "type": "STRING", "nullable": False, "key_role": "FK"},
                             {"name": "event_at", "type": "TIMESTAMP", "nullable": False}]},
            ],
            "relationships": [{"from": "interaction.customer_id", "to": "customer.customer_id"}],
        },
        "mapping_plan": {
            "source_schema_ref": {"schema_id": "schema-001", "sha256": "hash-1"},
            "type_inference_ref": {"type_profile_sha256": "profile-1"},
            "source_to_target": [
                {"source_column": "cust_no", "target_table": "customer", "target_column": "customer_id",
                 "transform": {"op": "string_trim", "args": {}}},
                {"source_column": "name", "target_table": "customer", "target_column": "customer_name"},
                {"source_column": "recv_no", "target_table": "interaction", "target_column": "interaction_id"},
                {"source_column": "cust_no", "target_table": "interaction", "target_column": "customer_id",
                 "transform": {"op": "string_trim", "args": {}}},
                {"source_column": "recv_at", "target_table": "interaction", "target_column": "event_at",
                 "transform": {"op": "parse_timestamp", "args": {"format": "yyyyMMdd"}}},
            ],
            "relationships": [{"target_fk": "interaction.customer_id", "references": "customer.customer_id",
                               "resolution": {"op": "resolve_target_key", "source_key": "cust_no"}}],
            "load_order": ["customer", "interaction"],
            "validations": [{"target": "customer.customer_id", "rule": "not_null"}],
        },
    }


def prepare(package):
    return planning.prepare_plan(package, SILVER_COLUMNS, "digest")


def codes(exc):
    return [item["code"] for item in exc.diagnostics]


class RequestTests(unittest.TestCase):
    def test_valid_request_and_optional_revision(self):
        req = request()
        self.assertIsNone(req.source_schema_revision)
        with_rev = contracts.ExecutionRequest.from_mapping({**REQUEST, "source_schema_revision": "3"})
        self.assertEqual(with_rev.source_schema_revision, "3")
        self.assertNotEqual(req.fingerprint(), with_rev.fingerprint())

    def test_json_string_accepted(self):
        self.assertEqual(contracts.ExecutionRequest.from_mapping(json.dumps(REQUEST)).file_id, "in-001")

    def test_missing_unknown_blank_and_bad_characters_rejected(self):
        for payload in (
            {k: v for k, v in REQUEST.items() if k != "dq_run_id"},
            {**REQUEST, "extra": "x"},
            {**REQUEST, "batch_id": " "},
            {**REQUEST, "batch_id": " b"},
            {**REQUEST, "file_id": "a'b"},
            {**REQUEST, "file_id": 5},
        ):
            with self.assertRaises(errors.GateError) as ctx:
                contracts.ExecutionRequest.from_mapping(payload)
            self.assertEqual(ctx.exception.code, errors.REQUEST_INVALID)
        with self.assertRaises(errors.GateError):
            contracts.ExecutionRequest.from_mapping("{not json")


class ProviderTests(unittest.TestCase):
    def test_default_and_sql_without_implementation_fail_closed(self):
        for mode in ("", None, "SQL", "sql"):
            provider = contracts.build_authorization_provider(mode)
            with self.assertRaises(errors.GateError) as ctx:
                provider.get_release_authorization(request())
            self.assertEqual(ctx.exception.code, errors.AUTHORIZATION_UNAVAILABLE)

    def test_unknown_mode_rejected(self):
        with self.assertRaises(errors.GateError):
            contracts.build_authorization_provider("APPROVE_ALL")

    def test_dev_fixture_requires_explicit_dev_environment(self):
        kwargs = dict(fixture_package_uri="u", fixture_package_sha256="s")
        for env in ("", "prod", "production", "staging"):
            with self.assertRaises(errors.GateError) as ctx:
                contracts.build_authorization_provider("DEV_FIXTURE", environment=env, **kwargs)
            self.assertEqual(ctx.exception.code, errors.DEV_FIXTURE_NOT_PERMITTED)
        with self.assertRaises(errors.GateError):
            contracts.build_authorization_provider("DEV_FIXTURE", environment="dev")

    def test_dev_fixture_blocked_when_environment_variable_says_prod(self):
        with mock.patch.dict(os.environ, {contracts.ENVIRONMENT_VARIABLE: "prod"}):
            with self.assertRaises(errors.GateError):
                contracts.build_authorization_provider(
                    "DEV_FIXTURE", environment="dev", fixture_package_uri="u", fixture_package_sha256="s")

    def test_dev_fixture_is_tagged_and_passes_authorization_gate(self):
        env = {k: v for k, v in os.environ.items() if k != contracts.ENVIRONMENT_VARIABLE}
        with mock.patch.dict(os.environ, env, clear=True):
            provider = contracts.build_authorization_provider(
                "DEV_FIXTURE", environment="dev", fixture_package_uri="u", fixture_package_sha256="s")
        self.assertEqual(provider.mode, config.EXECUTION_MODE_DEV_FIXTURE)
        gates.check_authorization(request(), provider.get_release_authorization(request()))


def authorization(**changes):
    base = dict(
        authorization_ref="ref-1", mapping_release_id="release-001", mapping_revision="mapping-r2",
        target_model_id="tm-001", target_model_revision="target-r3", mapping_status="APPROVED",
        target_model_status="APPROVED", release_status="ACTIVE", execution_permitted=True,
        scope_file_id="in-001", scope_batch_id="batch-001", source_schema_id="schema-001",
        source_schema_sha256="hash-1", required_target_set_applicable=True,
        required_target_set_confirmed=True, package_uri="uri", package_sha256="digest")
    base.update(changes)
    return contracts.ReleaseAuthorization(**base)


class AuthorizationGateTests(unittest.TestCase):
    def check(self, **changes):
        with self.assertRaises(errors.GateError) as ctx:
            gates.check_authorization(request(), authorization(**changes))
        return ctx.exception.code

    def test_approved_passes(self):
        gates.check_authorization(request(), authorization())

    def test_failures_have_distinct_codes(self):
        self.assertEqual(self.check(mapping_status="REVOKED"), errors.MAPPING_REVOKED)
        self.assertEqual(self.check(release_status="REVOKED"), errors.MAPPING_REVOKED)
        self.assertEqual(self.check(mapping_status="DRAFT"), errors.MAPPING_NOT_APPROVED)
        self.assertEqual(self.check(target_model_status="REVOKED"), errors.TARGET_MODEL_REVOKED)
        self.assertEqual(self.check(target_model_status="DRAFT"), errors.TARGET_MODEL_NOT_APPROVED)
        self.assertEqual(self.check(release_status="INACTIVE"), errors.RELEASE_NOT_ACTIVE)
        self.assertEqual(self.check(execution_permitted=False), errors.EXECUTION_NOT_PERMITTED)
        self.assertEqual(self.check(scope_batch_id="other"), errors.SOURCE_SCOPE_MISMATCH)
        self.assertEqual(self.check(source_schema_sha256="x"), errors.SOURCE_SCHEMA_MISMATCH)
        self.assertEqual(self.check(required_target_set_confirmed=False), errors.REQUIRED_TARGET_SET_UNCONFIRMED)
        self.assertEqual(self.check(mapping_revision="other"), errors.AUTHORIZATION_REFERENCE_MISMATCH)
        self.assertEqual(self.check(package_sha256=""), errors.RELEASE_PACKAGE_UNREADABLE)

    def test_unconfirmed_target_set_ignored_when_not_applicable(self):
        gates.check_authorization(request(), authorization(
            required_target_set_applicable=False, required_target_set_confirmed=False))

    def test_non_authorization_response_rejected(self):
        with self.assertRaises(errors.GateError) as ctx:
            gates.check_authorization(request(), {"approved": True})
        self.assertEqual(ctx.exception.code, errors.AUTHORIZATION_UNAVAILABLE)


class FakeSnapshots:
    def __init__(self, snapshot):
        self.snapshot = snapshot

    def get_snapshot(self, *_):
        return self.snapshot


class FakeSchemas:
    def __init__(self, schema):
        self.schema = schema

    def get_schema(self, _):
        return self.schema


class FakeDq:
    def __init__(self, run):
        self.run = run

    def get_run(self, _):
        return self.run


def snapshot(**changes):
    base = dict(status="PUBLISHED", silver_snapshot_id="snap-1", file_id="in-001", batch_id="batch-001",
                table="LH_MAPS_SILVER__dbo.silver_file_x", dq_run_id="dq-001", schema_id="schema-001",
                schema_hash="hash-1", delta_version=5, row_count=3, copy_status="COMPLETED")
    base.update(changes)
    return contracts.SilverSnapshot(**base)


def schema(**changes):
    base = dict(schema_id="schema-001", schema_hash="hash-1", column_names=("cust_no",))
    base.update(changes)
    return contracts.SourceSchema(**base)


def dq_run(**changes):
    base = dict(dq_run_id="dq-001", run_status="SUCCEEDED", publish_status="CANDIDATE_PUBLISHED",
                file_id="in-001", batch_id="batch-001", rule_revision="dq-r4", schema_id="schema-001")
    base.update(changes)
    return contracts.DqRunInfo(**base)


class SnapshotGateTests(unittest.TestCase):
    def check(self, snap=None, sch=None, run=None, expect=None):
        args = (request(), FakeSnapshots(snap if snap is not None else snapshot()),
                FakeSchemas(sch if sch is not None else schema()), FakeDq(run if run is not None else dq_run()))
        if expect is None:
            return gates.check_snapshot_schema_and_dq(*args)
        with self.assertRaises(errors.GateError) as ctx:
            gates.check_snapshot_schema_and_dq(*args)
        self.assertEqual(ctx.exception.code, expect)

    def test_all_four_conditions_pass(self):
        self.assertEqual(self.check().delta_version, 5)

    def test_only_a_completed_copy_can_be_mapped(self):
        for status in (None, "NOT_REQUIRED", "PENDING", "FAILED"):
            with self.subTest(copy_status=status):
                self.check(snap=snapshot(copy_status=status), expect=errors.SILVER_COPY_NOT_COMPLETED)

    def test_snapshot_must_exist_and_be_published(self):
        class Missing(FakeSnapshots):
            pass
        with self.assertRaises(errors.GateError) as ctx:
            gates.check_snapshot_schema_and_dq(request(), Missing(None), FakeSchemas(schema()), FakeDq(dq_run()))
        self.assertEqual(ctx.exception.code, errors.SILVER_NOT_PUBLISHED)
        for status in ("PUBLISHING", "FAILED"):
            self.check(snap=snapshot(status=status), expect=errors.SILVER_NOT_PUBLISHED)

    def test_snapshot_without_delta_version_is_not_reproducible_and_never_falls_back(self):
        self.check(snap=snapshot(delta_version=None), expect=errors.SILVER_SNAPSHOT_NOT_REPRODUCIBLE)

    def test_snapshot_of_another_scope_rejected(self):
        self.check(snap=snapshot(batch_id="other"), expect=errors.SILVER_SNAPSHOT_MISMATCH)

    def test_schema_identity_must_agree_across_request_snapshot_registry(self):
        self.check(sch=schema(schema_hash="other"), expect=errors.SOURCE_SCHEMA_MISMATCH)
        self.check(snap=snapshot(schema_hash=None), expect=errors.SOURCE_SCHEMA_MISMATCH)
        self.check(snap=snapshot(schema_id="other"), expect=errors.SOURCE_SCHEMA_MISMATCH)
        with self.assertRaises(errors.GateError):
            gates.check_snapshot_schema_and_dq(request(), FakeSnapshots(snapshot()), FakeSchemas(None), FakeDq(dq_run()))

    def test_dq_checks_are_separate_facts(self):
        with self.assertRaises(errors.GateError) as ctx:
            gates.check_snapshot_schema_and_dq(request(), FakeSnapshots(snapshot()), FakeSchemas(schema()), FakeDq(None))
        self.assertEqual(ctx.exception.code, errors.DQ_NOT_SUCCESS)
        self.check(run=dq_run(run_status="FAILED"), expect=errors.DQ_NOT_SUCCESS)
        self.check(run=dq_run(publish_status="NOT_PUBLISHED"), expect=errors.DQ_CANDIDATE_NOT_PUBLISHED)
        self.check(snap=snapshot(dq_run_id="dq-other"), expect=errors.DQ_VERSION_MISMATCH)
        self.check(run=dq_run(rule_revision="dq-r9"), expect=errors.DQ_VERSION_MISMATCH)
        self.check(run=dq_run(batch_id="other"), expect=errors.DQ_VERSION_MISMATCH)
        self.check(run=dq_run(schema_id="other"), expect=errors.DQ_VERSION_MISMATCH)

    def test_published_silver_does_not_stand_in_for_dq_success(self):
        self.check(snap=snapshot(status="PUBLISHED"), run=dq_run(run_status="FAILED"), expect=errors.DQ_NOT_SUCCESS)


class PackageTests(unittest.TestCase):
    def test_digest_is_checked_on_exact_text(self):
        text = json.dumps(make_package())
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        self.assertEqual(planning.load_package(text, digest)["mapping_release_id"], "release-001")
        with self.assertRaises(errors.GateError) as ctx:
            planning.load_package(text + " ", digest)
        self.assertEqual(ctx.exception.code, errors.RELEASE_PACKAGE_DIGEST_MISMATCH)

    def test_wrong_package_type_and_bad_json(self):
        for text in ("{}", "[1]"):
            digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
            with self.assertRaises(errors.GateError) as ctx:
                planning.load_package(text, digest)
            self.assertEqual(ctx.exception.code, errors.RELEASE_PACKAGE_UNREADABLE)

    def test_references_must_match_request(self):
        planning.check_package_references(make_package(), request())
        package = make_package()
        package["mapping_revision"] = "other"
        with self.assertRaises(errors.GateError) as ctx:
            planning.check_package_references(package, request())
        self.assertEqual(ctx.exception.code, errors.RELEASE_REFERENCE_MISMATCH)
        package = make_package()
        package["mapping_plan"]["source_schema_ref"]["sha256"] = "x"
        with self.assertRaises(errors.GateError) as ctx:
            planning.check_package_references(package, request())
        self.assertEqual(ctx.exception.code, errors.SOURCE_SCHEMA_MISMATCH)

    def test_type_inference_ref_requires_profile_hash_but_not_run_id(self):
        self.assertEqual(planning.type_inference_ref(make_package()), (None, "profile-1"))
        package = make_package()
        package["mapping_plan"]["type_inference_ref"]["type_inference_run_id"] = "ti-1"
        self.assertEqual(planning.type_inference_ref(package), ("ti-1", "profile-1"))
        for ref in (None, {}, {"type_inference_run_id": "ti-1"}, {"type_profile_sha256": " "}):
            package = make_package()
            package["mapping_plan"]["type_inference_ref"] = ref
            with self.assertRaises(errors.PlanError) as ctx:
                planning.type_inference_ref(package)
            self.assertEqual(ctx.exception.code, errors.TYPE_INFERENCE_REF_MISSING)


class BindingTests(unittest.TestCase):
    def test_binds_exact_and_case_insensitive_names(self):
        package = make_package()
        package["mapping_plan"]["source_to_target"][0]["source_column"] = "CUST_NO"
        bound = planning.bind_source_columns(package, SILVER_COLUMNS)
        self.assertEqual(bound["CUST_NO"], "cust_no")

    def test_missing_ambiguous_and_reserved_columns_reported_together(self):
        package = make_package()
        rows = package["mapping_plan"]["source_to_target"]
        rows[0]["source_column"] = "nope"
        rows[1]["source_column"] = "__maps_meta_file_id"
        with self.assertRaises(errors.PlanError) as ctx:
            planning.bind_source_columns(package, SILVER_COLUMNS)
        self.assertEqual(codes(ctx.exception), [errors.SOURCE_COLUMN_NOT_FOUND] * 2)
        self.assertEqual(ctx.exception.stage, config.STAGE_BIND)

    def test_exact_match_wins_over_case_variants(self):
        bound = planning.bind_source_columns(make_package(), SILVER_COLUMNS + ["CUST_NO"])
        self.assertEqual(bound["cust_no"], "cust_no")

    def test_ambiguous_when_only_case_differs_and_no_exact_match(self):
        package = make_package()
        package["mapping_plan"]["source_to_target"][0]["source_column"] = "Cust_No"
        with self.assertRaises(errors.PlanError) as ctx:
            planning.bind_source_columns(package, [c for c in SILVER_COLUMNS if c != "cust_no"] + ["CUST_NO", "cust_NO"])
        self.assertEqual(codes(ctx.exception), [errors.SOURCE_COLUMN_AMBIGUOUS] * 2)  # Cust_No and cust_no

    def test_missing_record_id_column_stops_run_without_generating_one(self):
        columns = [c for c in SILVER_COLUMNS if c != config.RECORD_ID_COLUMN]
        with self.assertRaises(errors.PlanError) as ctx:
            planning.bind_source_columns(make_package(), columns)
        self.assertEqual(ctx.exception.code, errors.SOURCE_RECORD_ID_MISSING)


class PlanValidationTests(unittest.TestCase):
    def fail(self, package, expected):
        with self.assertRaises(errors.PlanError) as ctx:
            prepare(package)
        self.assertIn(expected, codes(ctx.exception))
        return ctx.exception

    def test_valid_plan_orders_parent_before_child(self):
        plan = prepare(make_package())
        self.assertEqual(plan.load_order, ("customer", "interaction"))
        self.assertEqual(plan.tables["interaction"].foreign_keys[0].parent_table, "customer")
        self.assertEqual(plan.package_sha256, "digest")

    def test_load_order_derived_when_not_declared(self):
        package = make_package()
        del package["mapping_plan"]["load_order"]
        self.assertEqual(prepare(package).load_order, ("customer", "interaction"))

    def test_wrong_declared_load_order_rejected(self):
        package = make_package()
        package["mapping_plan"]["load_order"] = ["interaction", "customer"]
        self.fail(package, errors.LOAD_ORDER_INVALID)

    def test_required_target_unmapped(self):
        package = make_package()
        package["mapping_plan"]["source_to_target"].pop(2)  # interaction_id
        self.fail(package, errors.REQUIRED_TARGET_UNMAPPED)
        package = make_package()
        package["mapping_plan"]["unmapped_required_targets"] = ["x"]
        self.fail(package, errors.REQUIRED_TARGET_UNMAPPED)

    def test_unknown_table_column_and_duplicate_mapping(self):
        package = make_package()
        package["mapping_plan"]["source_to_target"].append(
            {"source_column": "name", "target_table": "ghost", "target_column": "x"})
        self.fail(package, errors.TARGET_TABLE_NOT_FOUND)
        package = make_package()
        package["mapping_plan"]["source_to_target"].append(
            {"source_column": "name", "target_table": "customer", "target_column": "ghost"})
        self.fail(package, errors.TARGET_COLUMN_NOT_FOUND)
        package = make_package()
        package["mapping_plan"]["source_to_target"].append(
            {"source_column": "name", "target_table": "customer", "target_column": "customer_name"})
        self.fail(package, errors.TARGET_COLUMN_DUPLICATED)

    def test_unsupported_and_invalid_transforms(self):
        for op, expected in (("concat", errors.UNSUPPORTED_TRANSFORM), ("totally_unknown", errors.UNSUPPORTED_TRANSFORM)):
            package = make_package()
            package["mapping_plan"]["source_to_target"][1]["transform"] = {"op": op, "args": {}}
            error = self.fail(package, expected)
            self.assertIn("not implemented" if op == "concat" else "unknown", error.diagnostics[0]["detail"])
        package = make_package()
        package["mapping_plan"]["source_to_target"][4]["transform"] = {"op": "parse_timestamp", "args": {}}
        self.fail(package, errors.TRANSFORM_ARGS_INVALID)
        package = make_package()
        package["mapping_plan"]["source_to_target"][4]["transform"] = {
            "op": "parse_timestamp", "args": {"format": "yyyy'; DROP TABLE x; --"}}
        self.fail(package, errors.TRANSFORM_ARGS_INVALID)

    def test_transform_cannot_be_code(self):
        package = make_package()
        package["mapping_plan"]["source_to_target"][1]["transform"] = {"op": "__import__('os').system('x')", "args": {}}
        self.fail(package, errors.UNSUPPORTED_TRANSFORM)

    def test_output_type_must_match_target_type(self):
        package = make_package()
        package["mapping_plan"]["source_to_target"][4]["transform"] = {"op": "string_trim", "args": {}}
        self.fail(package, errors.TRANSFORM_TYPE_MISMATCH)

    def test_key_policy_must_be_declared_and_supported(self):
        package = make_package()
        del package["target_model"]["tables"][0]["key_policy"]
        self.fail(package, errors.KEY_POLICY_UNDEFINED)
        package = make_package()
        package["target_model"]["tables"][0]["key_policy"]["strategy"] = "GENERATE"
        self.fail(package, errors.KEY_POLICY_UNSUPPORTED)
        package = make_package()
        package["target_model"]["tables"][0]["key_policy"]["on_duplicate_in_batch"] = "KEEP_FIRST"
        self.fail(package, errors.KEY_POLICY_UNSUPPORTED)
        package = make_package()
        package["target_model"]["tables"][0]["key_policy"].pop("on_duplicate_in_batch")
        self.fail(package, errors.KEY_POLICY_UNDEFINED)

    def test_relationship_resolution_rules(self):
        package = make_package()
        package["mapping_plan"]["relationships"][0]["resolution"] = {"op": "create_parent"}
        self.fail(package, errors.RELATIONSHIP_RESOLUTION_UNSUPPORTED)
        package = make_package()
        package["mapping_plan"]["relationships"] = []
        self.fail(package, errors.RELATIONSHIP_RESOLUTION_UNSUPPORTED)
        package = make_package()
        package["mapping_plan"]["relationships"][0]["resolution"]["source_key"] = "name"
        self.fail(package, errors.RELATIONSHIP_RESOLUTION_UNSUPPORTED)
        package = make_package()
        package["target_model"]["relationships"][0]["to"] = "customer.ghost"
        self.fail(package, errors.RELATIONSHIP_REFERENCE_INVALID)
        package = make_package()
        package["target_model"]["relationships"][0]["on_missing_policy"] = "CREATE_PARENT"
        self.fail(package, errors.KEY_POLICY_UNSUPPORTED)

    def test_cycle_and_self_reference_rejected_before_execution(self):
        package = make_package()
        package["target_model"]["relationships"].append({"from": "customer.customer_name", "to": "interaction.interaction_id"})
        package["mapping_plan"]["relationships"].append(
            {"target_fk": "customer.customer_name", "references": "interaction.interaction_id",
             "resolution": {"op": "resolve_target_key"}})
        self.fail(package, errors.RELATIONSHIP_CYCLE)
        package = make_package()
        package["target_model"]["relationships"][0] = {"from": "customer.customer_name", "to": "customer.customer_id"}
        self.fail(package, errors.RELATIONSHIP_CYCLE)

    def test_validation_rules_and_dispositions(self):
        package = make_package()
        package["mapping_plan"]["validations"].append({"target": "customer.customer_name", "rule": "regex_match"})
        self.fail(package, errors.UNSUPPORTED_VALIDATION)
        package = make_package()
        package["mapping_plan"]["validations"].append(
            {"target": "customer.customer_id", "rule": "not_null", "on_fail": "REJECT_ROW"})
        self.fail(package, errors.DISPOSITION_UNSUPPORTED)
        package = make_package()
        package["mapping_plan"]["validations"].append(
            {"target": "customer.customer_name", "rule": "max_length", "args": {"max": 10}, "on_fail": "WARN"})
        plan = prepare(package)
        rule = [r for r in plan.tables["customer"].rules if r.rule == "max_length"][0]
        self.assertEqual((rule.on_fail, rule.error_code), ("WARN", errors.VALUE_TOO_LONG))

    def test_engine_and_registry_version_compatibility(self):
        package = make_package()
        package["engine"]["min_engine_version"] = "9.0.0"
        self.fail(package, errors.ENGINE_VERSION_INCOMPATIBLE)
        package = make_package()
        package["engine"]["transform_registry_version"] = "other"
        self.fail(package, errors.REGISTRY_VERSION_MISMATCH)
        package = make_package()
        package["plan_schema_version"] = "2.0"
        self.fail(package, errors.PLAN_SCHEMA_UNSUPPORTED)

    def test_all_problems_reported_not_only_first(self):
        package = make_package()
        package["mapping_plan"]["source_to_target"][1]["transform"] = {"op": "concat", "args": {}}
        package["mapping_plan"]["source_to_target"].pop(2)
        error = self.fail(package, errors.UNSUPPORTED_TRANSFORM)
        self.assertIn(errors.REQUIRED_TARGET_UNMAPPED, codes(error))
        self.assertEqual(error.stage, config.STAGE_PLAN_VALIDATE)

    def test_candidate_table_is_separate_from_gold_and_cannot_inject(self):
        self.assertEqual(config.gold_candidate_table_identifier("customer"),
                         "LH_MAPS_GOLD__candidate.mapping_customer")
        with self.assertRaises(ValueError):
            config.gold_candidate_table_identifier("a.b")

    def test_target_contract_is_readable_without_source_columns(self):
        plan = planning.target_plan(make_package())
        self.assertEqual(plan.load_order, ("customer", "interaction"))
        self.assertEqual(plan.tables["interaction"].pk, ("interaction_id",))

    def test_gold_table_name_cannot_inject(self):
        with self.assertRaises(ValueError):
            config.gold_target_table_identifier("a; DROP TABLE b")


class RegistryTests(unittest.TestCase):
    def test_describe_lists_supported_and_unimplemented(self):
        info = registry.describe_registry()
        self.assertIn("parse_date", info["transforms"])
        self.assertNotIn("concat", info["transforms"])
        self.assertIn("concat", info["known_unimplemented_transforms"])
        self.assertFalse(set(info["transforms"]) & set(info["known_unimplemented_transforms"]))

    def test_transform_argument_checks(self):
        self.assertIsNone(registry.transform_problem("cast", {"to": "INT"}))
        self.assertEqual(registry.transform_problem("cast", {"to": "DECIMAL"})[0], errors.TRANSFORM_ARGS_INVALID)
        self.assertEqual(registry.transform_problem("string_trim", {"x": 1})[0], errors.TRANSFORM_ARGS_INVALID)
        self.assertEqual(registry.transform_problem("value_map", {"mapping": {}})[0], errors.TRANSFORM_ARGS_INVALID)
        self.assertIsNone(registry.transform_problem("value_map", {"mapping": {"a": "b"}}))
        self.assertEqual(registry.transform_problem("", {})[0], errors.PLAN_MALFORMED)

    def test_validation_type_applicability(self):
        self.assertEqual(registry.validation_problem("range", {"min": 1}, "STRING")[0], errors.TRANSFORM_TYPE_MISMATCH)
        self.assertIsNone(registry.validation_problem("range", {"min": 1}, "INT"))
        self.assertEqual(registry.validation_problem("max_length", {}, "STRING")[0], errors.TRANSFORM_ARGS_INVALID)

    def test_topological_order(self):
        order, cycle = planning.topological_order(["a", "b", "c"], [("a", "b"), ("b", "c")])
        self.assertEqual((order, cycle), (["a", "b", "c"], []))
        order, cycle = planning.topological_order(["a", "b"], [("a", "b"), ("b", "a")])
        self.assertEqual(cycle, ["a", "b"])


class ErrorCatalogTests(unittest.TestCase):
    def test_every_category_code_is_defined_and_categories_disjoint(self):
        groups = [errors.GATE_ERRORS, errors.PLAN_ERRORS, errors.ROW_ERRORS, errors.WRITE_ERRORS]
        for group in groups:
            for code in group:
                self.assertEqual(getattr(errors, code), code)
        union = set().union(*groups)
        self.assertEqual(len(union), sum(len(g) for g in groups))

    def test_row_errors_have_value_free_details(self):
        self.assertEqual(set(errors.ROW_ERROR_DETAIL), set(errors.ROW_ERRORS))


def stub_delta():
    try:
        import delta.tables  # noqa: F401
    except ImportError:
        delta = types.ModuleType("delta")
        tables = types.ModuleType("delta.tables")
        tables.DeltaTable = object
        delta.tables = tables
        sys.modules["delta"] = delta
        sys.modules["delta.tables"] = tables


class ImportSmokeTests(unittest.TestCase):
    """Spark-bound modules must at least import (catches NameError/typos at module level)."""

    def test_spark_bound_modules_import_with_stubbed_delta(self):
        stub_delta()
        for name in ("mapping_repository", "mapping_catalog", "mapping_engine", "mapping_pipeline"):
            module = __import__(f"data_pipeline.mapping_run.{name}", fromlist=["x"])
            self.assertTrue(module)

    def test_pipeline_rejects_unknown_type_profile_gate_mode(self):
        stub_delta()
        from data_pipeline.mapping_run import mapping_pipeline  # noqa: PLC0415

        with self.assertRaises(ValueError):
            mapping_pipeline.MappingExecutionPipeline(
                object(), authorization_provider=contracts.UnconfiguredAuthorizationProvider(),
                snapshot_catalog=object(), schema_catalog=object(), dq_catalog=object(),
                type_profile_catalog=object(), package_reader=object(), type_profile_gate="OFF")

    def test_type_profile_hash_is_order_independent_and_ignores_sampling(self):
        stub_delta()
        from data_pipeline.mapping_run import mapping_catalog  # noqa: PLC0415

        rows = [
            {"column_position": 2, "column_name": "b", "inferred_data_type": "DATE", "inference_status": "SUCCESS",
             "sample_count": 5},
            {"column_position": 1, "column_name": "a", "inferred_data_type": "STRING", "inference_status": "SUCCESS",
             "sample_count": 9},
        ]
        first = mapping_catalog.compute_type_profile_sha256(rows)
        shuffled = copy.deepcopy(list(reversed(rows)))
        shuffled[0]["sample_count"] = 1
        self.assertEqual(first, mapping_catalog.compute_type_profile_sha256(shuffled))
        shuffled[1]["inferred_data_type"] = "INTEGER"
        self.assertNotEqual(first, mapping_catalog.compute_type_profile_sha256(shuffled))


if __name__ == "__main__":
    unittest.main()
