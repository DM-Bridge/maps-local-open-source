"""반려 파일 Bronze 삭제(bronze_delete) 검증. PySpark 없이 실행된다."""

import importlib
import json
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
VALIDATION = ROOT / "fabric/Data_Pipeline_Validation"
NOTEBOOK = VALIDATION / "bronze_delete.Notebook"
BUILTIN = NOTEBOOK / "Resources/builtin"

sys.path.insert(0, str(BUILTIN))
delete = importlib.import_module("bronze_delete.delete")
sys.path.remove(str(BUILTIN))

FILE_A = "0b6f1c1e-3d2a-4c5b-9e7f-1a2b3c4d5e6f"
FILE_B = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
BATCH = "11111111-2222-3333-4444-555555555555"
OTHER_BATCH = "99999999-2222-3333-4444-555555555555"
CUSTOMER = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
OTHER_CUSTOMER = "bbbbbbbb-bbbb-cccc-dddd-eeeeeeeeeeee"
FULL_COLUMNS = ["a", delete.FILE_ID_COLUMN, delete.BATCH_ID_COLUMN, delete.CUSTOMER_ID_COLUMN]


class FakeCatalog:
    """tables: identifier -> {type, columns, versions: {version: set(tuple)}} (마지막 버전이 현재)."""

    def __init__(self):
        self.tables = {}
        self.ledger = {}
        self.dropped = []
        self.fail_drop = False
        self.fail_describe = None

    def add(self, file_id, rows, type_="MANAGED", columns=None, history=None):
        versions = dict(history or {})
        versions[max(versions, default=-1) + 1] = set(rows)
        self.tables[delete.bronze_table_identifier(file_id)] = {
            "type": type_, "columns": FULL_COLUMNS if columns is None else columns, "versions": versions,
        }

    def describe_table(self, identifier):
        if self.fail_describe:
            raise self.fail_describe
        table = self.tables.get(identifier)
        return None if table is None else {"type": table["type"], "location": "abfss://x"}

    def columns(self, identifier):
        return self.tables[identifier]["columns"]

    def lineage(self, identifier, version=None):
        versions = self.tables[identifier]["versions"]
        return set(versions[max(versions) if version is None else version])

    def history_versions(self, identifier):
        return sorted(self.tables[identifier]["versions"], reverse=True)

    def drop_table(self, identifier):
        if self.fail_drop:
            raise RuntimeError("drop denied")
        self.dropped.append(identifier)
        del self.tables[identifier]

    def ledger_get(self, file_id):
        return self.ledger.get(file_id)

    def ledger_put(self, file_id, batch_id, customer_id, status, evidence):
        self.ledger[file_id] = {
            "file_id": file_id, "batch_id": batch_id, "customer_id": customer_id, "status": status,
        }


def run(catalog, file_id=FILE_A, batch=BATCH, customer=CUSTOMER):
    return delete.delete_bronze_file(None, file_id, batch, customer, catalog=catalog)


ROW_A = (FILE_A, BATCH, CUSTOMER)
ROW_B = (FILE_B, BATCH, CUSTOMER)


class DeleteTests(unittest.TestCase):
    def test_table_name_follows_bronze_load_rule(self):
        self.assertEqual(delete.bronze_table_name(FILE_A), "bronze_file_0b6f1c1e3d2a4c5b9e7f1a2b3c4d5e6f")
        self.assertEqual(
            delete.bronze_table_identifier(FILE_A),
            "`LH_MAPS_Bronze__dbo`.`bronze_file_0b6f1c1e3d2a4c5b9e7f1a2b3c4d5e6f`",
        )

    def test_deletes_only_target_and_keeps_other_file_in_same_batch(self):
        c = FakeCatalog()
        c.add(FILE_A, [ROW_A])
        c.add(FILE_B, [ROW_B])
        result = run(c)
        self.assertEqual(result["status"], "DELETED")
        self.assertEqual(c.dropped, [delete.bronze_table_identifier(FILE_A)])
        self.assertIn(delete.bronze_table_identifier(FILE_B), c.tables)
        self.assertEqual(c.ledger[FILE_A]["status"], "DELETED")

    def test_zero_row_table_is_verified_from_history(self):
        c = FakeCatalog()
        c.add(FILE_A, [], history={0: {ROW_A}, 1: {ROW_A}})
        result = run(c)
        self.assertEqual(result["status"], "DELETED")
        self.assertEqual(result["evidence"], "TABLE_HISTORY")

    def test_zero_row_table_without_history_evidence_fails_without_delete(self):
        c = FakeCatalog()
        c.add(FILE_A, [], history={0: set()})
        with self.assertRaises(delete.BronzeDeleteError):
            run(c)
        self.assertEqual(c.dropped, [])
        self.assertEqual(c.ledger, {})

    def test_retry_after_delete_succeeds_via_ledger(self):
        c = FakeCatalog()
        c.add(FILE_A, [ROW_A])
        run(c)
        self.assertEqual(run(c)["status"], "ALREADY_DELETED")

    def test_retry_after_drop_when_final_ledger_write_was_lost(self):
        c = FakeCatalog()
        c.ledger[FILE_A] = {"file_id": FILE_A, "batch_id": BATCH, "customer_id": CUSTOMER, "status": "DELETING"}
        self.assertEqual(run(c)["status"], "ALREADY_DELETED")
        self.assertEqual(c.ledger[FILE_A]["status"], "DELETED")

    def test_missing_table_without_ledger_is_not_assumed_valid(self):
        c = FakeCatalog()
        with self.assertRaises(delete.BronzeDeleteError):
            run(c)

    def test_missing_table_with_ledger_for_other_owner_fails(self):
        c = FakeCatalog()
        c.ledger[FILE_A] = {"file_id": FILE_A, "batch_id": OTHER_BATCH, "customer_id": CUSTOMER, "status": "DELETED"}
        with self.assertRaises(delete.BronzeDeleteError):
            run(c)

    def test_wrong_customer_or_batch_fails_without_delete(self):
        for batch, customer in ((OTHER_BATCH, CUSTOMER), (BATCH, OTHER_CUSTOMER)):
            c = FakeCatalog()
            c.add(FILE_A, [ROW_A])
            with self.assertRaises(delete.BronzeDeleteError):
                run(c, batch=batch, customer=customer)
            self.assertEqual(c.dropped, [])
            self.assertIn(delete.bronze_table_identifier(FILE_A), c.tables)

    def test_table_holding_rows_of_another_owner_fails(self):
        c = FakeCatalog()
        c.add(FILE_A, [ROW_A, (FILE_A, OTHER_BATCH, CUSTOMER)])
        with self.assertRaises(delete.BronzeDeleteError):
            run(c)
        self.assertEqual(c.dropped, [])

    def test_missing_lineage_columns_fail(self):
        c = FakeCatalog()
        c.add(FILE_A, [ROW_A], columns=["a"])
        with self.assertRaises(delete.BronzeDeleteError):
            run(c)
        self.assertEqual(c.dropped, [])

    def test_external_table_is_not_deleted(self):
        c = FakeCatalog()
        c.add(FILE_A, [ROW_A], type_="EXTERNAL")
        with self.assertRaises(delete.BronzeDeleteError):
            run(c)
        self.assertEqual(c.dropped, [])

    def test_reload_after_deletion_is_not_deleted_by_old_request(self):
        c = FakeCatalog()
        c.add(FILE_A, [ROW_A])
        run(c)
        c.add(FILE_A, [ROW_A])  # 같은 file_id 재적재
        with self.assertRaises(delete.BronzeDeleteError):
            run(c)
        self.assertIn(delete.bronze_table_identifier(FILE_A), c.tables)

    def test_catalog_and_drop_errors_propagate(self):
        c = FakeCatalog()
        c.fail_describe = PermissionError("403 forbidden")
        with self.assertRaises(PermissionError):
            run(c)
        c = FakeCatalog()
        c.add(FILE_A, [ROW_A])
        c.fail_drop = True
        with self.assertRaises(RuntimeError):
            run(c)
        self.assertEqual(c.ledger[FILE_A]["status"], "DELETING")
        c.fail_drop = False
        self.assertEqual(run(c)["status"], "DELETED")  # 같은 식별자로 재시도

    def test_invalid_inputs_fail_before_catalog_access(self):
        c = FakeCatalog()
        c.fail_describe = AssertionError("must not be reached")
        bad = [
            ("", BATCH, CUSTOMER), (FILE_A, "", CUSTOMER), (FILE_A, BATCH, ""),
            (FILE_A.upper(), BATCH, CUSTOMER), (FILE_A.replace("-", ""), BATCH, CUSTOMER),
            ("../x", BATCH, CUSTOMER), (FILE_A, "not-a-uuid", CUSTOMER), (FILE_A, BATCH, "short"),
            (None, BATCH, CUSTOMER),
        ]
        for file_id, batch, customer in bad:
            with self.subTest(file_id=file_id, batch=batch, customer=customer):
                with self.assertRaises(ValueError):
                    run(c, file_id, batch, customer)


class _Rows(list):
    columns = []


class FakeSpark:
    def __init__(self, error):
        self.error = error

    def sql(self, _statement):
        raise self.error


class SparkCatalogErrorClassificationTests(unittest.TestCase):
    def test_only_table_not_found_means_absent(self):
        absent = delete.SparkCatalog(FakeSpark(Exception("[TABLE_OR_VIEW_NOT_FOUND] The table cannot be found")))
        self.assertIsNone(absent.describe_table("`t`"))
        for error in (Exception("Forbidden 403"), Exception("[SCHEMA_NOT_FOUND] schema")):
            with self.assertRaises(Exception):
                delete.SparkCatalog(FakeSpark(error)).describe_table("`t`")


class FabricDefinitionTests(unittest.TestCase):
    def test_pipeline_binds_exactly_three_required_string_inputs(self):
        pipeline = json.loads(
            (VALIDATION / "PL_BRONZE_DELETE.DataPipeline/pipeline-content.json").read_text(encoding="utf-8")
        )
        platform = json.loads(
            (NOTEBOOK / ".platform").read_text(encoding="utf-8")
        )
        activities = pipeline["properties"]["activities"]
        self.assertEqual(len(activities), 1)
        props = activities[0]["typeProperties"]
        self.assertEqual(props["notebookId"], platform["config"]["logicalId"])
        self.assertEqual(set(props["parameters"]), {"file_id", "batch_id", "customer_id"})
        for name, param in props["parameters"].items():
            self.assertEqual(param["value"]["value"], f"@pipeline().parameters.{name}")
        self.assertEqual(set(pipeline["properties"]["parameters"]), {"file_id", "batch_id", "customer_id"})
        self.assertEqual(activities[0]["policy"]["retry"], 0)

    def test_notebook_parameters_and_resource_loading(self):
        content = (NOTEBOOK / "notebook-content.py").read_text(encoding="utf-8")
        for name in ("file_id", "batch_id", "customer_id"):
            self.assertIn(f'{name} = ""', content)
        self.assertIn("notebookutils.nbResPath", content)
        self.assertIn("default_lakehouse_name\": \"LH_MAPS_Bronze\"", content)
        settings = json.loads((NOTEBOOK / "notebook-settings.json").read_text(encoding="utf-8"))
        self.assertEqual(settings.get("includeResourcesInGit"), "on")

    def test_bronze_load_settings_copy_matches_loader(self):
        for name in ("settings.py", "__init__.py"):
            self.assertEqual(
                (BUILTIN / "bronze_load" / name).read_text(encoding="utf-8"),
                (VALIDATION / "001_bronze_load.Notebook/Resources/builtin/bronze_load" / name).read_text(encoding="utf-8"),
            )

    def test_development_copy_matches_deployed_and_is_wired(self):
        dev = ROOT / "fabric/Development_bolyun"
        dev_nb = dev / "bronze_delete_blk.Notebook"
        for rel in ("Resources/builtin/bronze_delete/delete.py", "Resources/builtin/bronze_delete/__init__.py",
                    "Resources/builtin/bronze_load/settings.py", "Resources/builtin/bronze_load/__init__.py",
                    "notebook-content.py", "notebook-settings.json"):
            self.assertEqual((dev_nb / rel).read_text(encoding="utf-8"),
                             (NOTEBOOK / rel).read_text(encoding="utf-8"), rel)
        dev_pipeline = dev / "PL_BRONZE_DELETE Test.DataPipeline"
        content = json.loads((dev_pipeline / "pipeline-content.json").read_text(encoding="utf-8"))
        notebook_id = json.loads((dev_nb / ".platform").read_text(encoding="utf-8"))["config"]["logicalId"]
        self.assertEqual(content["properties"]["activities"][0]["typeProperties"]["notebookId"], notebook_id)
        ids = {json.loads(p.read_text(encoding="utf-8"))["config"]["logicalId"] for p in (
            dev_nb / ".platform", dev_pipeline / ".platform",
            NOTEBOOK / ".platform", VALIDATION / "PL_BRONZE_DELETE.DataPipeline/.platform")}
        self.assertEqual(len(ids), 4)  # 폴더 간 logicalId 중복 없음
        dev_ingest = (dev / "00_bronze_load Copy_blk.Notebook/Resources/builtin/bronze_load/ingest.py").read_text(encoding="utf-8")
        self.assertIn("f\"{BRONZE_TABLE_PREFIX}file_{file_id.replace('-', '')}\"", dev_ingest)

    def test_delete_name_rule_matches_ingest_source(self):
        ingest = (VALIDATION / "001_bronze_load.Notebook/Resources/builtin/bronze_load/ingest.py").read_text(encoding="utf-8")
        self.assertIn("f\"{BRONZE_TABLE_PREFIX}file_{file_id.replace('-', '')}\"", ingest)


if __name__ == "__main__":
    unittest.main()
