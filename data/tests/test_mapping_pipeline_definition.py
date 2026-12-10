"""Static checks for the Fabric pipelines that call the mapping run and Gold load notebooks.

No Fabric, Spark or network access: the pipeline definitions are JSON files in the repository.
They cannot prove that Fabric accepts the items or that a run succeeds; they prevent the
definitions from drifting away from the notebook parameters and from the fail-closed rules.
"""
import json
import os
import re
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
DEV = ROOT / "fabric" / "Development_bolyun"
NOTEBOOK = DEV / "007_mapping_run_blk.Notebook"
PROD = DEV / "PL_MAPPING.DataPipeline"
FIXTURE = DEV / "PL_MAPPING_DEV_FIXTURE.DataPipeline"
LOAD_NOTEBOOK = DEV / "008_gold_load_blk.Notebook"
LOAD = DEV / "PL_GOLD_LOAD.DataPipeline"
EXPORT_NOTEBOOK = DEV / "Target_Export.Notebook"
ZERO_WORKSPACE = "00000000-0000-0000-0000-000000000000"


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def notebook_parameters(notebook: Path = NOTEBOOK) -> list[str]:
    text = (notebook / "notebook-content.py").read_text(encoding="utf-8")
    cell = text.split("# PARAMETERS CELL ********************", 1)[1].split("# METADATA", 1)[0]
    return re.findall(r"(?m)^([a-z][a-z0-9_]*)\s*=", cell)


def activity(path: Path) -> dict:
    activities = read_json(path / "pipeline-content.json")["properties"]["activities"]
    assert len(activities) == 1, "exactly one notebook activity: no second processing path"
    return activities[0]


def passed(path: Path) -> dict:
    return activity(path)["typeProperties"]["parameters"]


def value_of(parameter: dict) -> str:
    value = parameter["value"]
    return value["value"] if isinstance(value, dict) else value


def is_expression(parameter: dict) -> bool:
    return isinstance(parameter["value"], dict) and parameter["value"].get("type") == "Expression"


class PipelineDefinitionTests(unittest.TestCase):
    def test_both_pipelines_call_the_mapping_notebook_by_its_logical_id(self):
        notebook_id = read_json(NOTEBOOK / ".platform")["config"]["logicalId"]
        for path in (PROD, FIXTURE):
            with self.subTest(pipeline=path.name):
                act = activity(path)
                self.assertEqual(act["type"], "TridentNotebook")
                self.assertEqual(act["typeProperties"]["notebookId"], notebook_id)
                self.assertEqual(act["typeProperties"]["workspaceId"], ZERO_WORKSPACE)

    def test_every_notebook_parameter_is_supplied_and_nothing_else(self):
        expected = set(notebook_parameters())
        self.assertEqual(expected, {"pipeline_run_id", "request_json", "authorization_mode", "environment",
                                    "fixture_package_uri", "fixture_package_sha256"})
        for path in (PROD, FIXTURE):
            with self.subTest(pipeline=path.name):
                self.assertEqual(set(passed(path)), expected)

    def test_pipeline_run_id_is_the_real_pipeline_run_id(self):
        for path in (PROD, FIXTURE):
            with self.subTest(pipeline=path.name):
                parameter = passed(path)["pipeline_run_id"]
                self.assertTrue(is_expression(parameter))
                self.assertEqual(value_of(parameter), "@pipeline().RunId")

    def test_request_comes_only_from_the_caller_parameter_and_defaults_to_empty(self):
        for path in (PROD, FIXTURE):
            with self.subTest(pipeline=path.name):
                self.assertEqual(value_of(passed(path)["request_json"]), "@pipeline().parameters.request_json")
                declared = read_json(path / "pipeline-content.json")["properties"]["parameters"]
                self.assertEqual(declared["request_json"], {"type": "string", "defaultValue": ""})

    def test_production_pipeline_fixes_sql_approval_and_exposes_no_approval_inputs(self):
        parameters = passed(PROD)
        self.assertEqual(value_of(parameters["authorization_mode"]), "SQL")
        self.assertFalse(is_expression(parameters["authorization_mode"]))
        for name in ("environment", "fixture_package_uri", "fixture_package_sha256"):
            self.assertEqual(value_of(parameters[name]), "")
            self.assertFalse(is_expression(parameters[name]))
        declared = read_json(PROD / "pipeline-content.json")["properties"]["parameters"]
        self.assertEqual(set(declared), {"request_json"})

    def test_fixture_pipeline_is_explicit_dev_only(self):
        parameters = passed(FIXTURE)
        self.assertEqual(value_of(parameters["authorization_mode"]), "DEV_FIXTURE")
        declared = read_json(FIXTURE / "pipeline-content.json")["properties"]["parameters"]
        self.assertEqual(declared["environment"]["defaultValue"], "dev")
        # No package by default: DEV_FIXTURE refuses to run without an explicit uri and sha256.
        self.assertEqual(declared["fixture_package_uri"]["defaultValue"], "")
        self.assertEqual(declared["fixture_package_sha256"]["defaultValue"], "")
        self.assertNotIn("authorization_mode", declared)
        description = read_json(FIXTURE / ".platform")["metadata"]["description"]
        self.assertIn("DEV_FIXTURE", description)

    def test_failure_is_never_retried_or_swallowed(self):
        for path in (PROD, FIXTURE):
            with self.subTest(pipeline=path.name):
                act = activity(path)
                self.assertEqual(act["policy"]["retry"], 0)
                self.assertRegex(act["policy"]["timeout"], r"^\d+\.\d{2}:\d{2}:\d{2}$")
                self.assertNotEqual(act["policy"]["timeout"], "0.00:00:00")
                self.assertEqual(act["dependsOn"], [])
                self.assertNotIn("onFail", json.dumps(act))

    def test_platform_files_are_valid_and_logical_ids_are_unique(self):
        existing = {}
        for platform in (ROOT / "fabric").rglob(".platform"):
            logical = read_json(platform)["config"]["logicalId"]
            existing.setdefault(logical, []).append(platform)
        for path, name in ((PROD, "PL_MAPPING"), (FIXTURE, "PL_MAPPING_DEV_FIXTURE")):
            with self.subTest(pipeline=name):
                platform = read_json(path / ".platform")
                self.assertEqual(platform["metadata"]["type"], "DataPipeline")
                self.assertEqual(platform["metadata"]["displayName"], name)
                self.assertEqual(path.name, f"{name}.DataPipeline")
                self.assertEqual(len(existing[platform["config"]["logicalId"]]), 1)

    def test_no_secret_like_value_is_in_the_definitions(self):
        for path in (PROD, FIXTURE):
            text = (path / "pipeline-content.json").read_text(encoding="utf-8").lower()
            for word in ("password", "secret", "token", "apikey", "connectionstring", "bearer"):
                self.assertNotIn(word, text)

    def test_notebook_returns_the_run_summary_as_its_exit_value(self):
        text = (NOTEBOOK / "notebook-content.py").read_text(encoding="utf-8")
        self.assertIn("notebookutils.notebook.exit(json.dumps(summary", text)
        self.assertIn("pipeline_run_id=pipeline_run_id", text)
        # The notebook must not swallow a failed run: the exception has to reach the activity.
        self.assertNotRegex(text, r"(?m)^\s*except\b")


def load_activities() -> dict:
    activities = read_json(LOAD / "pipeline-content.json")["properties"]["activities"]
    assert [a["name"] for a in activities] == ["Gold_Load", "Target_Export"], "one Gold write, then the export"
    return {a["name"]: a for a in activities}


class GoldLoadPipelineDefinitionTests(unittest.TestCase):
    def test_it_calls_the_gold_load_notebook_first_without_retry(self):
        act = load_activities()["Gold_Load"]
        self.assertEqual(act["type"], "TridentNotebook")
        self.assertEqual(act["typeProperties"]["notebookId"],
                         read_json(LOAD_NOTEBOOK / ".platform")["config"]["logicalId"])
        self.assertEqual(act["typeProperties"]["workspaceId"], ZERO_WORKSPACE)
        self.assertEqual((act["policy"]["retry"], act["dependsOn"]), (0, []))

    def test_export_runs_only_after_a_successful_gold_load_with_that_runs_ids(self):
        act = load_activities()["Target_Export"]
        self.assertEqual(act["type"], "TridentNotebook")
        self.assertEqual(act["typeProperties"]["notebookId"],
                         read_json(EXPORT_NOTEBOOK / ".platform")["config"]["logicalId"])
        self.assertEqual(act["typeProperties"]["workspaceId"], ZERO_WORKSPACE)
        self.assertEqual(act["dependsOn"], [{"activity": "Gold_Load", "dependencyConditions": ["Succeeded"]}])
        self.assertEqual(act["policy"]["retry"], 0)
        parameters = act["typeProperties"]["parameters"]
        self.assertEqual(set(parameters), set(notebook_parameters(EXPORT_NOTEBOOK)))
        self.assertEqual(value_of(parameters["pipeline_run_id"]), "@pipeline().RunId")
        for name in ("customer_id", "batch_id", "gold_load_run_id"):
            self.assertTrue(is_expression(parameters[name]))
            self.assertEqual(value_of(parameters[name]),
                             f"@json(activity('Gold_Load').output.result.exitValue).{name}")
        # The values the expressions read are the ones the Gold load bridge returns.
        bridge = (ROOT / "src/data_pipeline/mapping_run/notebook_bridge.py").read_text(encoding="utf-8")
        self.assertIn('"customer_id": claimed["customerId"], "batch_id": request.batch_id', bridge)

    def test_export_notebook_returns_its_summary_and_does_not_swallow_failures(self):
        text = (EXPORT_NOTEBOOK / "notebook-content.py").read_text(encoding="utf-8")
        self.assertEqual(notebook_parameters(EXPORT_NOTEBOOK),
                         ["pipeline_run_id", "customer_id", "batch_id", "gold_load_run_id"])
        self.assertLess(text.index("require_complete(summary)"),
                        text.index("notebookutils.notebook.exit(json.dumps(summary"))
        self.assertNotRegex(text, r"(?m)^\s*except\b")
        platform = read_json(EXPORT_NOTEBOOK / ".platform")
        self.assertEqual((platform["metadata"]["type"], platform["metadata"]["displayName"]),
                         ("Notebook", "Target_Export"))
        logical = [read_json(p)["config"]["logicalId"] for p in (ROOT / "fabric").rglob(".platform")]
        self.assertEqual(logical.count(platform["config"]["logicalId"]), 1)

    def test_caller_names_the_run_and_approval_is_fixed_to_sql(self):
        parameters = load_activities()["Gold_Load"]["typeProperties"]["parameters"]
        self.assertEqual(set(parameters), set(notebook_parameters(LOAD_NOTEBOOK)))
        declared = read_json(LOAD / "pipeline-content.json")["properties"]["parameters"]
        self.assertEqual(declared, {name: {"type": "string", "defaultValue": ""}
                                    for name in ("request_json", "mapping_run_id")})
        for name in declared:
            self.assertEqual(value_of(parameters[name]), f"@pipeline().parameters.{name}")
        self.assertEqual(value_of(parameters["pipeline_run_id"]), "@pipeline().RunId")
        self.assertEqual(value_of(parameters["authorization_mode"]), "SQL")
        for name in ("authorization_mode", "environment", "fixture_package_uri", "fixture_package_sha256"):
            self.assertFalse(is_expression(parameters[name]))

    def test_items_are_valid_unique_and_free_of_secrets(self):
        logical = [read_json(p)["config"]["logicalId"] for p in (ROOT / "fabric").rglob(".platform")]
        for path, kind, name in ((LOAD, "DataPipeline", "PL_GOLD_LOAD"),
                                 (LOAD_NOTEBOOK, "Notebook", "008_gold_load_blk")):
            platform = read_json(path / ".platform")
            self.assertEqual((platform["metadata"]["type"], platform["metadata"]["displayName"]), (kind, name))
            self.assertEqual(logical.count(platform["config"]["logicalId"]), 1)
        text = (LOAD / "pipeline-content.json").read_text(encoding="utf-8").lower()
        for word in ("password", "secret", "token", "apikey", "connectionstring", "bearer"):
            self.assertNotIn(word, text)
        notebook = (LOAD_NOTEBOOK / "notebook-content.py").read_text(encoding="utf-8")
        self.assertIn("notebookutils.notebook.exit(json.dumps(summary", notebook)
        self.assertNotRegex(notebook, r"(?m)^\s*except\b")


SETTINGS = {
    "MAPS_EXECUTION_TENANT_ID": "11111111-1111-4111-8111-111111111111",
    "MAPS_EXECUTION_CLIENT_ID": "22222222-2222-4222-8222-222222222222",
    "MAPS_EXECUTION_API_CLIENT_ID": "33333333-3333-4333-8333-333333333333",
    "MAPS_EXECUTION_KEY_VAULT_SECRET_NAME": "synthetic-name",
    "MAPS_EXECUTION_KEY_VAULT_URL": "https://vault.example.test",
    "MAPS_EXECUTION_API_URL": "https://api.example.test",
    "MAPS_EXECUTION_ONELAKE_ROOT": "abfss://workspace@onelake.dfs.fabric.microsoft.com/lakehouse/Files/pipeline",
}


class GoldLoadExecutionSettingsTests(unittest.TestCase):
    """The Gold load notebook loads the SQL execution settings itself, like the mapping notebook."""

    @staticmethod
    def source(notebook: Path) -> str:
        return (notebook / "notebook-content.py").read_text(encoding="utf-8")

    def settings_block(self, notebook: Path) -> str:
        return self.source(notebook).split("    required_keys = (", 1)[1].split(
            'print("SQL execution configuration not loaded for this mode.")', 1)[0]

    def run_settings_cell(self, mode: str, configuration) -> dict:
        """Execute the notebook's settings code with a fake notebookutils; return the loaded values."""
        cell = self.source(LOAD_NOTEBOOK).split("# CELL ********************", 1)[1]
        cell = cell.split("builtin_resource_root = ", 1)[0]
        with tempfile.TemporaryDirectory() as folder, mock.patch.dict(os.environ, {}, clear=True):
            if configuration is not None:
                (Path(folder) / "env").mkdir()
                (Path(folder) / "env" / "mapping_execution_dev.json").write_text(
                    json.dumps(configuration), encoding="utf-8")
            utils = SimpleNamespace(nbResPath=folder, fs=SimpleNamespace(exists=lambda path: True))
            exec(compile(cell, "gold_load_settings", "exec"),
                 {"notebookutils": utils, "authorization_mode": mode})
            return dict(os.environ)

    def test_same_environment_and_settings_checks_as_the_mapping_notebook(self):
        environment = re.compile(r'# META     "environment": \{\n(?:# META .*\n){2}')
        expected = environment.search(self.source(NOTEBOOK))
        self.assertIsNotNone(expected)
        self.assertIn(expected.group(0), self.source(LOAD_NOTEBOOK))
        self.assertEqual(self.settings_block(LOAD_NOTEBOOK), self.settings_block(NOTEBOOK))

    def test_sql_mode_loads_the_settings_file_before_the_bridge_import(self):
        self.assertEqual(self.run_settings_cell("SQL", SETTINGS), SETTINGS)
        text = self.source(LOAD_NOTEBOOK)
        self.assertLess(text.index("os.environ.update(validated)"), text.index("from mapping_run.notebook_bridge"))

    def test_sql_mode_without_settings_stops(self):
        with self.assertRaisesRegex(RuntimeError, "ENV_MAPS_AI_Dev"):
            self.run_settings_cell("SQL", None)

    def test_dev_fixture_mode_does_not_need_the_settings_file(self):
        self.assertEqual(self.run_settings_cell("DEV_FIXTURE", None), {})


if __name__ == "__main__":
    unittest.main()
