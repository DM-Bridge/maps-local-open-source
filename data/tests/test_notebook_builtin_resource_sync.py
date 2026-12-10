import ast
import json
import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS = {
    "schema": ROOT / "fabric/Development_bolyun/001_schema_management_blk.Notebook",
    "canonical": ROOT / "fabric/Development_bolyun/002_canonical_loading_blk.Notebook",
    "type_inference": ROOT / "fabric/Development_bolyun/003_type_inference_blk.Notebook",
    "dq": ROOT / "fabric/Development_bolyun/005_dq_run_blk.Notebook",
    "profiling": ROOT / "fabric/Development_bolyun/004_profiling_blk.Notebook",
    "silver_load": ROOT / "fabric/Development_bolyun/006_silver_load_blk.Notebook",
    "mapping_run": ROOT / "fabric/Development_bolyun/007_mapping_run_blk.Notebook",
    "gold_load": ROOT / "fabric/Development_bolyun/008_gold_load_blk.Notebook",
    "target_export": ROOT / "fabric/Development_bolyun/Target_Export.Notebook",
}
MODULE_MIRRORS = {
    "common/__init__.py": ["schema", "canonical", "type_inference", "dq"],
    "common/config.py": ["schema", "canonical", "type_inference", "dq"],
    "common/logging_utils.py": ["schema", "canonical"],
    "schema_management/__init__.py": ["schema", "canonical"],
    "schema_management/schema_hasher.py": ["schema", "canonical"],
    "schema_management/schema_repository.py": ["schema", "canonical"],
    "schema_management/file_schema_repository.py": ["schema", "canonical"],
    "schema_management/schema_extractor.py": ["schema"],
    "type_inference/__init__.py": ["type_inference"],
    "type_inference/inference_config.py": ["type_inference"],
    "type_inference/inference_rules.py": ["type_inference"],
    "type_inference/inference_repository.py": ["type_inference"],
    "type_inference/inference_reader.py": ["type_inference"],
    "type_inference/inference_runner.py": ["type_inference"],
    "type_inference/inference_json_writer.py": ["type_inference"],
    "type_inference/display_type_rules.py": ["type_inference"],
    "canonical_loading/__init__.py": ["canonical"],
    "canonical_loading/canonical_transformer.py": ["canonical"],
    "canonical_loading/canonical_writer.py": ["canonical"],
    "dq/__init__.py": ["dq"],
    "dq/dq_config.py": ["dq"],
    "dq/technical_rules.py": ["dq"],
    "dq/dq_runner.py": ["dq"],
    "dq/spark_worker_functions.py": ["dq"],
    "dq/dq_repository.py": ["dq"],
    "dq/dq_orchestrator.py": ["dq"],
    "dq/dq_identity.py": ["dq"],
    "dq/semantic_dq.py": ["dq"],
    "semantic/__init__.py": ["type_inference", "profiling", "dq"],
    "semantic/semantic_config.py": ["type_inference", "profiling", "dq"],
    "semantic/semantic_detection.py": ["type_inference", "profiling", "dq"],
    "semantic/semantic_expressions.py": ["type_inference", "profiling", "dq"],
    "silver_load/__init__.py": ["silver_load"],
    "silver_load/silver_config.py": ["silver_load"],
    "silver_load/silver_repository.py": ["silver_load"],
    "silver_load/silver_loader.py": ["silver_load"],
}
# The mapping run, Gold load and Target export notebooks carry the whole mapping_run package.
MODULE_MIRRORS.update({
    f"mapping_run/{path.name}": ["mapping_run", "gold_load", "target_export"]
    for path in sorted((ROOT / "src/data_pipeline/mapping_run").glob("*.py"))
})
MODULE_MIRRORS.update({
    f"target_export/{path.name}": ["target_export"]
    for path in sorted((ROOT / "src/data_pipeline/target_export").glob("*.py"))
})


class NotebookBuiltinResourceSyncTests(unittest.TestCase):
    def test_builtin_modules_match_source_modules(self):
        for relative_path, notebook_names in MODULE_MIRRORS.items():
            source = ROOT / "src" / "data_pipeline" / relative_path
            self.assertTrue(source.is_file(), f"Missing source module: {source}")
            source_text = source.read_text(encoding="utf-8")
            for notebook_name in notebook_names:
                target = NOTEBOOKS[notebook_name] / "Resources" / "builtin" / relative_path
                self.assertTrue(target.is_file(), f"Missing built-in resource: {target}")
                self.assertEqual(
                    target.read_text(encoding="utf-8"),
                    source_text,
                    f"Built-in resource is out of sync: {target}",
                )

    def test_mapping_notebooks_require_every_mapping_run_module(self):
        modules = {name for name in MODULE_MIRRORS if name.startswith("mapping_run/")}
        for notebook_name in ("mapping_run", "gold_load"):
            content = (NOTEBOOKS[notebook_name] / "notebook-content.py").read_text(encoding="utf-8")
            match = re.search(r"^required_resources = ([\[(].*?^[\])])", content, re.S | re.M)
            self.assertIsNotNone(match, notebook_name)
            self.assertEqual(set(ast.literal_eval(match.group(1))), modules)

    def test_target_export_notebook_requires_every_module_it_carries(self):
        content = (NOTEBOOKS["target_export"] / "notebook-content.py").read_text(encoding="utf-8")
        match = re.search(r"^required_resources = ([\[(].*?^[\])])", content, re.S | re.M)
        self.assertIsNotNone(match)
        self.assertEqual(set(ast.literal_eval(match.group(1))),
                         {name for name in MODULE_MIRRORS if name.startswith(("mapping_run/", "target_export/"))})

    def test_notebooks_do_not_import_modules_from_lakehouse_files(self):
        for notebook_name, notebook_dir in NOTEBOOKS.items():
            content = (notebook_dir / "notebook-content.py").read_text(encoding="utf-8")
            self.assertNotIn("/lakehouse/default/Files/sources/data_pipeline", content)
            self.assertIn("notebookutils.nbResPath", content)

    def test_type_inference_requires_batch_parameter_and_filters_bronze_rows(self):
        content = (NOTEBOOKS["type_inference"] / "notebook-content.py").read_text(
            encoding="utf-8"
        )
        self.assertIn('batch_id = ""', content)
        self.assertIn("BRONZE_BATCH_ID_COLUMN", content)
        self.assertIn("F.col(BRONZE_BATCH_ID_COLUMN) == batch_id", content)
        self.assertIn("F.col(BRONZE_FILE_ID_COLUMN) == file_id", content)

    def test_bronze_pipeline_passes_batch_id_and_ingestion_persists_lineage(self):
        pipeline_path = ROOT / "fabric/Development_bolyun/PL_BRONZE_LOAD Test.DataPipeline/pipeline-content.json"
        pipeline = json.loads(pipeline_path.read_text(encoding="utf-8"))
        bronze_activity = next(
            activity for activity in pipeline["properties"]["activities"]
            if activity.get("name") == "Bronze_Load"
        )
        self.assertEqual(
            bronze_activity["typeProperties"]["parameters"]["batch_id"]["value"]["value"],
            "@pipeline().parameters.batch_id",
        )

        bronze_notebook = (
            ROOT / "fabric/Development_bolyun/00_bronze_load Copy_blk.Notebook/notebook-content.py"
        ).read_text(encoding="utf-8")
        self.assertIn("batch_id=batch_id", bronze_notebook)
        ingest_module = (
            ROOT
            / "fabric/Development_bolyun/00_bronze_load Copy_blk.Notebook/Resources/builtin/bronze_load/ingest.py"
        ).read_text(encoding="utf-8")
        self.assertIn('"batch_id": batch_id', ingest_module)
        self.assertIn('f"{LINEAGE_PREFIX}{name}"', ingest_module)

    def test_builtin_resources_are_included_in_git(self):
        for notebook_dir in NOTEBOOKS.values():
            settings = json.loads(
                (notebook_dir / "notebook-settings.json").read_text(encoding="utf-8")
            )
            self.assertEqual(settings.get("includeResourcesInGit"), "on")

    def test_deployed_semantic_notebooks_match_development_notebooks(self):
        deploy = ROOT / "fabric/Data_Pipeline_Validation"
        pairs = {
            "type_inference": "003_data_type_inference.Notebook",
            "profiling": "004_profiling_run.Notebook",
            "dq": "technical_dq.Notebook",
        }
        for key, deployed_name in pairs.items():
            roots = (NOTEBOOKS[key], deploy / deployed_name)
            listings = [
                {
                    path.relative_to(root).as_posix()
                    for path in [root / "notebook-content.py", *(root / "Resources").rglob("*")]
                    if path.is_file() and "__pycache__" not in path.parts
                }
                for root in roots
            ]
            self.assertEqual(listings[0], listings[1], key)
            for relative in sorted(listings[0]):
                self.assertEqual(
                    (roots[0] / relative).read_text(encoding="utf-8"),
                    (roots[1] / relative).read_text(encoding="utf-8"),
                    f"{deployed_name} differs from development: {relative}",
                )

    def test_notebooks_require_every_semantic_resource_they_import(self):
        needed = {
            "type_inference": {"semantic_config.py", "semantic_detection.py"},
            "profiling": {
                "semantic_config.py", "semantic_detection.py", "semantic_expressions.py",
            },
            "dq": {"semantic_config.py", "semantic_expressions.py"},
        }
        for key, modules in needed.items():
            content = (NOTEBOOKS[key] / "notebook-content.py").read_text(encoding="utf-8")
            block = content.split("required_resources = [", 1)[1].split("\n]", 1)[0]
            for module in modules:
                self.assertIn(f'"semantic/{module}"', block, key)

    def test_dq_rule_catalogs_match_source_catalogs(self):
        source_root = ROOT / "src/data_pipeline/dq/rules"
        target_root = NOTEBOOKS["dq"] / "Resources/builtin/dq/rules"
        for name in ("technical_dq_rule_def.csv", "technical_cleansing_rule_def.csv"):
            self.assertEqual(
                (target_root / name).read_text(encoding="utf-8"),
                (source_root / name).read_text(encoding="utf-8"),
            )

    def test_dq_notebook_has_required_parameters_and_builtins(self):
        content = (NOTEBOOKS["dq"] / "notebook-content.py").read_text(encoding="utf-8")
        for parameter in ("pipeline_run_id", "batch_id", "file_id", "attempt_no"):
            self.assertIn(f"{parameter} =", content)
        self.assertIn("run_file_dq(", content)
        self.assertIn("notebookutils.nbResPath", content)

    def test_test_pipeline_runs_schema_then_type_inference_inside_sequential_foreach(self):
        pipeline_path = ROOT / "fabric/Development_bolyun/PL_BRONZE_LOAD Test.DataPipeline/pipeline-content.json"
        pipeline = json.loads(pipeline_path.read_text(encoding="utf-8"))
        foreach = next(
            activity for activity in pipeline["properties"]["activities"]
            if activity.get("name") == "ForEach_File"
        )
        self.assertTrue(foreach["typeProperties"]["isSequential"])
        activities = foreach["typeProperties"]["activities"]
        self.assertEqual(
            [activity["name"] for activity in activities],
            ["Schema_Management", "Data_Type_inference", "Technical_DQ"],
        )
        self.assertEqual(
            activities[1]["dependsOn"],
            [{"activity": "Schema_Management", "dependencyConditions": ["Succeeded"]}],
        )
        self.assertEqual(
            activities[2]["dependsOn"],
            [{"activity": "Data_Type_inference", "dependencyConditions": ["Succeeded"]}],
        )


if __name__ == "__main__":
    unittest.main()
