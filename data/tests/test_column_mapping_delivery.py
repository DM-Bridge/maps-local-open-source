"""Synthetic producer contract tests; no Fabric, Spark, or writes."""
import hashlib
import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from data_pipeline.mapping_run.column_mapping_delivery import DeliveryError, DeliveryScope, inspect_delivery


def encode(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def digest(value):
    return hashlib.sha256(value).hexdigest()


class ColumnMappingDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.scope = DeliveryScope("customer-1", "batch-1", "t-1", "decision-1", "a"*64,
                                   "file-1", "schema-1", "b"*64)
        _, self.mapping_key, self.target_key = self.scope.object_keys()
        self.rule = dict(approvalId="approval-1", sourceColumnId="column-1", sourceColumn="SOURCE",
                         sourceDataType="STRING", targetTableId="ENTITY", targetTable="ENTITY",
                         targetColumnId="target-1", targetColumn="ID", targetDataType="STRING",
                         migrationAction="APPLY")
        self.target = dict(schemaVersion="maps-target-model-delivery-2", executionAllowed=False,
                           customerId="customer-1", batchId="batch-1", targetVersion="t-1",
                           targetDecisionId="decision-1", structureFingerprint="c"*64, targetFingerprint="d"*64,
                           mappingRevision="a"*64, mappingResultVersion="result-1", mappingResultFingerprint="e"*64,
                           mappingSource=dict(fileId="file-1", schemaId="schema-1", schemaHash="b"*64,
                                              schemaRevision="r1", sourceSystem="SYS", sourceTable="SRC"),
                           tables=[dict(tableId="ENTITY", tableName="ENTITY", columns=[
                               dict(columnId="target-1", columnName="ID", dataType="STRING", key="PK", nullable="N")])],
                           mappingRules=[self.rule])
        row = {k: v for k, v in self.rule.items() if k not in ("approvalId", "migrationAction")}
        self.mapping = dict(schemaVersion="maps-column-mapping-delivery-1", executionAllowed=False,
                            customerId="customer-1", batchId="batch-1",
                            targetRef=dict(targetVersion="t-1", targetDecisionId="decision-1", targetModelId=None,
                                           structureFingerprint="c"*64, targetFingerprint="d"*64,
                                           targetModelObjectKey=self.target_key),
                            mappingRef=dict(mappingReleaseId=None, mappingRevision="a"*64,
                                            mappingResultVersion="result-1", mappingResultFingerprint="e"*64),
                            source=dict(fileId="file-1", sourceSchemaId="schema-1", sourceSchemaSha256="b"*64,
                                        sourceSchemaRevision="r1", sourceSystem="SYS", sourceTable="SRC"),
                            linkKey="tableId+columnId", linkScope="targetVersion",
                            mappings=[dict(row, mappingId="approval-1", transform=dict(operation="identity",
                                argumentState="provided", args=dict(sourceFormat=None, constantValue=None,
                                                                    valueMap=None, codeGroupId=None)))])

    def documents(self):
        target = encode(self.target)
        self.mapping["targetRef"]["targetModelSha256"] = digest(target)
        mapping = encode(self.mapping)
        receipt = encode(dict(schemaVersion="maps-column-mapping-delivery-receipt-1", executionAllowed=False,
                              targetVersion="t-1", targetDecisionId="decision-1", mappingRevision="a"*64,
                              objectKey=self.mapping_key, sha256=digest(mapping),
                              targetModelObjectKey=self.target_key, targetModelSha256=digest(target)))
        return receipt, mapping, target

    def inspect(self):
        return inspect_delivery(self.scope, *self.documents())

    def test_verified_link_projects_engine_row_without_authorization(self):
        result = self.inspect()
        self.assertFalse(result["execution_allowed"])
        self.assertEqual(result["source_to_target"], [
            dict(target_table="ENTITY", target_column="ID", source_column="SOURCE",
                 transform=dict(op="identity", args={}))])
        self.assertIn("RELEASE_AUTHORIZATION_REQUIRED", result["blockers"])
        self.assertNotIn("package_type", result)

    def test_receipt_digest_mismatch(self):
        receipt, mapping, target = self.documents()
        with self.assertRaisesRegex(DeliveryError, "receipt_digest_mismatch"):
            inspect_delivery(self.scope, receipt, mapping + b" ", target)

    def test_target_name_mismatch_even_when_hashes_match(self):
        self.target["tables"][0]["columns"][0]["columnName"] = "OTHER"
        with self.assertRaisesRegex(DeliveryError, "target_link_mismatch"):
            self.inspect()

    def test_mapping_cannot_omit_reviewed_link(self):
        self.mapping["mappings"] = []
        with self.assertRaisesRegex(DeliveryError, "review_link_coverage_mismatch"):
            self.inspect()

    def test_source_schema_mismatch(self):
        self.mapping["source"]["sourceSchemaSha256"] = "f"*64
        with self.assertRaisesRegex(DeliveryError, "source_scope_mismatch"):
            self.inspect()

    def test_unresolved_transform_does_not_default_to_identity(self):
        self.mapping["mappings"][0]["transform"].update(operation=None, argumentState="unresolved")
        result = self.inspect()
        self.assertEqual(result["source_to_target"], [])
        self.assertIn("TRANSFORM_ARGUMENTS_UNRESOLVED", result["blockers"])
        self.assertIn("REQUIRED_TARGET_UNMAPPED", result["blockers"])

    def set_physical(self, physical):
        self.rule["targetDataType"] = physical
        self.mapping["mappings"][0]["targetDataType"] = physical
        self.target["tables"][0]["columns"][0]["dataType"] = physical

    def test_bounded_strings_preserve_type_and_enforce_length_in_preview(self):
        for physical, limit in (("VARCHAR(20)", 20), ("VARCHAR2(50)", 50),
                                ("NVARCHAR(100)", 100), ("VARCHAR(8000)", 8000)):
            with self.subTest(physical=physical):
                self.set_physical(physical)
                result = self.inspect()
                self.assertEqual(result["target_columns"][0]["physical_data_type"], physical)
                self.assertEqual(result["target_columns"][0]["engine_type"], "STRING")
                self.assertEqual(result["validations"], [
                    dict(target="ENTITY.ID", rule="max_length", args=dict(max=limit),
                         on_fail="QUARANTINE_ROW")])
                self.assertEqual(len(result["source_to_target"]), 1)
                self.assertNotIn("PHYSICAL_TYPE_POLICY_REQUIRED", result["blockers"])
                self.assertFalse(result["execution_allowed"])

    def test_invalid_or_unsupported_types_remain_blocked(self):
        for physical in ("VARCHAR(0)", "VARCHAR(8001)", "VARCHAR2(4001)",
                         "VARCHAR2(50 BYTE)", "NUMBER(18,2)", "DECIMAL(18,2)", "CHAR(5)"):
            with self.subTest(physical=physical):
                self.set_physical(physical)
                result = self.inspect()
                self.assertIn("PHYSICAL_TYPE_POLICY_REQUIRED", result["blockers"])
                self.assertEqual(result["source_to_target"], [])
                self.assertEqual(result["validations"], [])

    def test_unmapped_nullable_column_keeps_length_constraint(self):
        self.target["tables"][0]["columns"].append(
            dict(columnId="target-2", columnName="OPTIONAL", dataType="VARCHAR2(50)", key="", nullable="Y"))
        result = self.inspect()
        self.assertEqual(result["target_columns"][1]["physical_data_type"], "VARCHAR2(50)")
        self.assertEqual(result["validations"][0]["args"], {"max": 50})

    def test_exclusion_is_not_an_engine_link(self):
        self.target["mappingRules"].append(dict(approvalId="exclude-1", migrationAction="EXCLUDE",
                                                 sourceColumnId="column-2", sourceColumn="UNUSED",
                                                 targetTableId=None, targetColumnId=None))
        result = self.inspect()
        self.assertEqual(result["reviewed_link_count"], 1)
        self.assertEqual(len(result["source_to_target"]), 1)
        self.assertFalse(result["execution_allowed"])

    def test_identity_is_not_silently_cast_to_integer(self):
        self.set_physical("INT")
        result = self.inspect()
        self.assertIn("TRANSFORM_TYPE_MISMATCH", result["blockers"])
        self.assertEqual(result["source_to_target"], [])

    def test_false_flag_cannot_be_changed_to_true(self):
        self.mapping["executionAllowed"] = True
        with self.assertRaisesRegex(DeliveryError, "execution_flag_invalid"):
            self.inspect()

    def test_date_arguments_project_registry_format(self):
        self.rule["targetDataType"] = "DATE"
        self.mapping["mappings"][0]["targetDataType"] = "DATE"
        self.target["tables"][0]["columns"][0]["dataType"] = "DATE"
        transform = self.mapping["mappings"][0]["transform"]
        transform["operation"] = "parse_date"
        transform["args"]["sourceFormat"] = "yyyyMMdd"
        self.assertEqual(self.inspect()["source_to_target"][0]["transform"],
                         dict(op="parse_date", args=dict(format="yyyyMMdd")))

    def use_boolean(self, operation="parse_boolean", value_map=None, source_format=None):
        self.set_physical("BOOLEAN")
        transform = self.mapping["mappings"][0]["transform"]
        transform["operation"] = operation
        transform["args"]["valueMap"] = {"Y": True, "N": False} if value_map is None else value_map
        transform["args"]["sourceFormat"] = source_format

    def test_boolean_target_accepts_explicit_value_table(self):
        self.use_boolean()
        result = self.inspect()
        self.assertEqual(result["source_to_target"], [
            dict(target_table="ENTITY", target_column="ID", source_column="SOURCE",
                 transform=dict(op="parse_boolean", args=dict(mapping={"Y": True, "N": False})))])
        self.assertNotIn("TRANSFORM_TYPE_MISMATCH", result["blockers"])
        self.assertIn("RELEASE_AUTHORIZATION_REQUIRED", result["blockers"])
        self.assertFalse(result["execution_allowed"])

    def test_boolean_target_still_blocks_plain_copy(self):
        self.set_physical("BOOLEAN")
        result = self.inspect()
        self.assertIn("TRANSFORM_TYPE_MISMATCH", result["blockers"])
        self.assertEqual(result["source_to_target"], [])

    def test_boolean_table_must_be_explicit_and_well_formed(self):
        bad = {"missing": None, "empty": {}, "string_values": {"Y": "true"}, "number_values": {"Y": 1},
               "blank_key": {"": True}, "padded_key": {" Y": True}, "not_object": ["Y"]}
        for name, value_map in bad.items():
            with self.subTest(case=name):
                self.use_boolean(value_map=value_map)
                if value_map is None:
                    self.mapping["mappings"][0]["transform"]["args"]["valueMap"] = None
                with self.assertRaises(DeliveryError):
                    self.inspect()

    def test_value_map_is_rejected_for_other_operations(self):
        self.use_boolean(operation="identity", value_map={"Y": True})
        with self.assertRaisesRegex(DeliveryError, "unexpected_value_map"):
            self.inspect()

    def test_boolean_operation_rejects_source_format(self):
        self.use_boolean(source_format="yyyyMMdd")
        with self.assertRaisesRegex(DeliveryError, "unexpected_source_format"):
            self.inspect()

    def test_boolean_operation_cannot_target_a_string_column(self):
        self.use_boolean()
        self.set_physical("VARCHAR(10)")
        result = self.inspect()
        self.assertIn("TRANSFORM_TYPE_MISMATCH", result["blockers"])
        self.assertEqual(result["source_to_target"], [])

    def use_cast(self, physical, **args):
        self.set_physical(physical)
        transform = self.mapping["mappings"][0]["transform"]
        transform["operation"] = "cast"
        transform["args"].update(args)

    def test_cast_targets_follow_the_target_column_type(self):
        for physical, engine_type in (("INT", "INT"), ("INTEGER", "INT"), ("LONG", "LONG"),
                                      ("BIGINT", "LONG"), ("DOUBLE", "DOUBLE")):
            with self.subTest(physical=physical):
                self.use_cast(physical)
                result = self.inspect()
                self.assertEqual(result["source_to_target"], [
                    dict(target_table="ENTITY", target_column="ID", source_column="SOURCE",
                         transform=dict(op="cast", args=dict(to=engine_type)))])
                self.assertNotIn("TRANSFORM_TYPE_MISMATCH", result["blockers"])
                self.assertNotIn("PHYSICAL_TYPE_POLICY_REQUIRED", result["blockers"])

    def test_cast_to_unsupported_numeric_types_stays_blocked(self):
        for physical in ("SMALLINT", "TINYINT", "FLOAT", "REAL", "DECIMAL(18,2)", "NUMERIC(10,0)", "NUMBER(5)"):
            with self.subTest(physical=physical):
                self.use_cast(physical)
                result = self.inspect()
                self.assertIn("PHYSICAL_TYPE_POLICY_REQUIRED", result["blockers"])
                self.assertEqual(result["source_to_target"], [])

    def test_cast_is_not_a_way_to_reach_other_target_types(self):
        for physical in ("VARCHAR(10)", "TEXT", "BOOLEAN", "DATE", "TIMESTAMP"):
            with self.subTest(physical=physical):
                self.use_cast(physical)
                result = self.inspect()
                self.assertIn("TRANSFORM_TYPE_MISMATCH", result["blockers"])
                self.assertEqual(result["source_to_target"], [])

    def test_cast_takes_no_arguments_from_the_producer(self):
        for args in (dict(sourceFormat="yyyyMMdd"), dict(valueMap={"1": True}),
                     dict(constantValue="1"), dict(codeGroupId="G1")):
            with self.subTest(args=args):
                self.use_cast("INT", **args)
                with self.assertRaises(DeliveryError):
                    self.inspect()

    def test_plain_copy_into_a_numeric_target_is_still_blocked(self):
        self.set_physical("LONG")
        result = self.inspect()
        self.assertIn("TRANSFORM_TYPE_MISMATCH", result["blockers"])
        self.assertEqual(result["source_to_target"], [])


if __name__ == "__main__":
    unittest.main()
