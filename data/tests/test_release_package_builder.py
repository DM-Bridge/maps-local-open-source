"""Delivery -> inspection -> release package -> engine plan validation, with synthetic data only."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from data_pipeline.mapping_run import mapping_config as config
from data_pipeline.mapping_run import mapping_plan as plan_module
from data_pipeline.mapping_run.column_mapping_delivery import DeliveryError, inspect_delivery
from data_pipeline.mapping_run.mapping_contracts import ExecutionRequest
from data_pipeline.mapping_run.release_package_builder import PackageBuildError, build_release_package
from test_column_mapping_delivery import ColumnMappingDeliveryTests

PROFILE = "9" * 64
POLICY = {"strategy": "FROM_SOURCE", "onDuplicateInBatch": "QUARANTINE_ALL"}


class BuilderTests(unittest.TestCase):
    def setUp(self):
        self.h = ColumnMappingDeliveryTests("setUp")
        self.h.setUp()

    def complete(self, profile=PROFILE, policy=POLICY):
        self.h.mapping["source"]["typeProfileSha256"] = profile
        self.h.target["mappingSource"]["typeProfileSha256"] = profile
        self.h.target["tables"][0]["keyPolicy"] = dict(policy)

    def inspect(self):
        return self.h.inspect()

    # ---- adapter: type profile ----
    def test_profile_is_projected_and_clears_only_its_blocker(self):
        self.complete()
        result = self.inspect()
        self.assertEqual(result["type_inference_ref"], {"type_profile_sha256": PROFILE})
        self.assertNotIn("TYPE_PROFILE_REQUIRED", result["blockers"])
        self.assertIn("RELEASE_AUTHORIZATION_REQUIRED", result["blockers"])
        self.assertIn("SILVER_DQ_GATE_REQUIRED", result["blockers"])

    def test_missing_profile_stays_blocked(self):
        result = self.inspect()
        self.assertIsNone(result["type_inference_ref"])
        self.assertIn("TYPE_PROFILE_REQUIRED", result["blockers"])

    def test_profile_must_be_valid_and_identical_in_both_documents(self):
        self.complete()
        self.h.target["mappingSource"]["typeProfileSha256"] = "8" * 64
        with self.assertRaisesRegex(DeliveryError, "type_profile_mismatch"):
            self.inspect()
        self.complete(profile="NOT-A-HASH")
        with self.assertRaisesRegex(DeliveryError, "type_profile_mismatch"):
            self.inspect()
        self.complete()
        del self.h.target["mappingSource"]["typeProfileSha256"]
        with self.assertRaisesRegex(DeliveryError, "type_profile_incomplete"):
            self.inspect()

    # ---- adapter: key policy ----
    def test_key_policy_is_projected_and_clears_only_its_blocker(self):
        self.complete()
        result = self.inspect()
        self.assertEqual(result["key_policies"],
                         {"ENTITY": {"strategy": "FROM_SOURCE", "on_duplicate_in_batch": "QUARANTINE_ALL"}})
        self.assertNotIn("KEY_POLICY_REQUIRED", result["blockers"])

    def test_missing_key_policy_stays_blocked_and_is_never_invented(self):
        result = self.inspect()
        self.assertEqual(result["key_policies"], {})
        self.assertIn("KEY_POLICY_REQUIRED", result["blockers"])

    def test_malformed_key_policy_is_rejected(self):
        for bad in ({"strategy": "FROM_SOURCE"}, {"strategy": "", "onDuplicateInBatch": "X"},
                    {"strategy": "A", "onDuplicateInBatch": "B", "extra": 1}):
            with self.subTest(policy=bad):
                self.complete()
                self.h.target["tables"][0]["keyPolicy"] = bad
                with self.assertRaisesRegex(DeliveryError, "key_policy_invalid"):
                    self.inspect()

    # ---- builder ----
    def build(self, release_id="dev-release-1"):
        self.complete()
        return build_release_package(self.inspect(), mapping_release_id=release_id)

    def test_builder_refuses_a_delivery_that_is_not_complete(self):
        with self.assertRaisesRegex(PackageBuildError, "DELIVERY_BLOCKED"):
            build_release_package(self.inspect(), mapping_release_id="r")

    def test_builder_needs_an_issued_release_id(self):
        self.complete()
        for bad in ("", "  ", None):
            with self.assertRaisesRegex(PackageBuildError, "RELEASE_ID_REQUIRED"):
                build_release_package(self.inspect(), mapping_release_id=bad)

    def test_builder_refuses_a_forged_execution_flag(self):
        self.complete()
        inspection = self.inspect()
        inspection["execution_allowed"] = True
        with self.assertRaisesRegex(PackageBuildError, "INSPECTION_INVALID"):
            build_release_package(inspection, mapping_release_id="r")

    def test_package_is_deterministic_and_has_a_stable_digest(self):
        a, b = self.build(), self.build()
        self.assertEqual(a["package_text"], b["package_text"])
        self.assertEqual(a["package_sha256"], b["package_sha256"])
        self.assertEqual(len(a["package_sha256"]), 64)

    def test_engine_accepts_the_built_package_end_to_end(self):
        built = self.build()
        fields = built["request_fields"]
        request = ExecutionRequest(
            silver_snapshot_id="snapshot-1", dq_run_id="dq-1", dq_rule_revision="rules-1",
            idempotency_key="idem-1", **fields)
        package = plan_module.load_package(built["package_text"], built["package_sha256"])
        plan_module.check_package_references(package, request)
        self.assertEqual(plan_module.type_inference_ref(package), (None, PROFILE))
        silver = ["SOURCE", config.RECORD_ID_COLUMN, config.FILE_ID_COLUMN, config.BATCH_ID_COLUMN]
        bound = plan_module.bind_source_columns(package, silver)
        execution = plan_module.validate_plan(package, bound)
        self.assertEqual(execution.mapping_release_id, "dev-release-1")
        self.assertEqual(execution.mapping_revision, "a" * 64)

    def test_engine_accepts_a_numeric_cast_target_end_to_end(self):
        self.complete()
        self.h.set_physical("LONG")
        self.h.target["tables"][0]["columns"][0]["key"] = "PK"
        transform = self.h.mapping["mappings"][0]["transform"]
        transform["operation"] = "cast"
        built = build_release_package(self.inspect(), mapping_release_id="dev-release-1")
        request = ExecutionRequest(
            silver_snapshot_id="snapshot-1", dq_run_id="dq-1", dq_rule_revision="rules-1",
            idempotency_key="idem-1", **built["request_fields"])
        package = plan_module.load_package(built["package_text"], built["package_sha256"])
        plan_module.check_package_references(package, request)
        silver = ["SOURCE", config.RECORD_ID_COLUMN, config.FILE_ID_COLUMN, config.BATCH_ID_COLUMN]
        plan_module.validate_plan(package, plan_module.bind_source_columns(package, silver))
        row = built["package"]["mapping_plan"]["source_to_target"][0]
        self.assertEqual(row["transform"], {"op": "cast", "args": {"to": "LONG"}})

    def test_engine_rejects_the_package_when_the_digest_differs(self):
        built = self.build()
        with self.assertRaises(Exception):
            plan_module.load_package(built["package_text"] + " ", built["package_sha256"])


if __name__ == "__main__":
    unittest.main()
