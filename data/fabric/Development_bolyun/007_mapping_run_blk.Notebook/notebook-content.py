# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "fad801d9-a180-4679-b139-c0aa4ab7c2be",
# META       "default_lakehouse_name": "LH_MAPS_Bronze",
# META       "default_lakehouse_workspace_id": "61328685-0422-4aff-b239-d862b0549a96",
# META       "known_lakehouses": [
# META         {
# META           "id": "345ebe9b-03e0-43bb-9bf6-268314fd704d"
# META         },
# META         {
# META           "id": "fad801d9-a180-4679-b139-c0aa4ab7c2be"
# META         },
# META         {
# META           "id": "3aa296ea-a9c1-44e4-89ac-c6bf359e1f82"
# META         },
# META         {
# META           "id": "682ef10e-0408-41f3-8c0b-88fa7dc5028f"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "7d0dabc9-98da-930c-458e-52670ab74c25",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# Cell 1. Preserve the mapping pipeline parameter contract.
# SQL_PREPARE is reserved for backend-dispatched preparation; PL_MAPPING fixes SQL.

# PARAMETERS CELL ********************

pipeline_run_id = ""
request_json = ""
authorization_mode = ""
environment = ""
fixture_package_uri = ""
fixture_package_sha256 = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 2. Built-in Resources 및 import

# CELL ********************

import json
import os
import sys
import uuid

from pathlib import Path
from uuid import UUID

from azure.identity import ClientSecretCredential


resource_base = notebookutils.nbResPath

if callable(resource_base):
    resource_base = resource_base()

resource_root = Path(resource_base)

config_path = (
    resource_root
    / "env"
    / "mapping_execution_dev.json"
)

if not config_path.is_file():
    raise FileNotFoundError(
        "Mapping execution configuration file not found. "
        "Verify that ENV_MAPS_AI_Dev is attached."
    )

with config_path.open("r", encoding="utf-8") as file:
    configuration = json.load(file)

if not isinstance(configuration, dict):
    raise RuntimeError(
        "Mapping execution configuration must be a JSON object."
    )

required_keys = (
    "MAPS_EXECUTION_TENANT_ID",
    "MAPS_EXECUTION_CLIENT_ID",
    "MAPS_EXECUTION_API_CLIENT_ID",
    "MAPS_EXECUTION_KEY_VAULT_URL",
    "MAPS_EXECUTION_KEY_VAULT_SECRET_NAME",
    "MAPS_EXECUTION_API_URL",
    "MAPS_EXECUTION_ONELAKE_ROOT",
)

uuid_keys = {
    "MAPS_EXECUTION_TENANT_ID",
    "MAPS_EXECUTION_CLIENT_ID",
    "MAPS_EXECUTION_API_CLIENT_ID",
}

validated = {}
missing = []
invalid = []

for key in required_keys:
    value = configuration.get(key)

    if not isinstance(value, str) or not value.strip():
        missing.append(key)
        continue

    value = value.strip()

    if key in uuid_keys:
        try:
            if UUID(value).int == 0:
                raise ValueError("Empty UUID")

        except ValueError:
            invalid.append(key)
            continue

    validated[key] = value

if missing or invalid:
    problems = []

    if missing:
        problems.append(
            "Missing keys: " + ", ".join(missing)
        )

    if invalid:
        problems.append(
            "Invalid keys: " + ", ".join(invalid)
        )

    raise RuntimeError(
        "Mapping execution configuration invalid. "
        + "; ".join(problems)
    )

os.environ.update(validated)

print("Configuration file: PASS")
print("Environment variables: PASS (7/7)")
print("Azure Identity import: PASS")

execution_root = os.environ["MAPS_EXECUTION_ONELAKE_ROOT"]

if not notebookutils.fs.exists(execution_root):
    raise FileNotFoundError(
        "OneLake execution root is unavailable."
    )

print("OneLake execution root access: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 3. Keep pipeline execution tracing.
# The bridge enforces SQL authorization and separately gates fixture execution.

# CELL ********************

builtin_root = resource_root / "builtin"

required_resources = (
    "mapping_run/__init__.py",
    "mapping_run/mapping_config.py",
    "mapping_run/mapping_errors.py",
    "mapping_run/mapping_contracts.py",
    "mapping_run/mapping_registry.py",
    "mapping_run/mapping_plan.py",
    "mapping_run/mapping_gates.py",
    "mapping_run/mapping_catalog.py",
    "mapping_run/mapping_repository.py",
    "mapping_run/mapping_engine.py",
    "mapping_run/mapping_pipeline.py",
    "mapping_run/gold_load.py",
    "mapping_run/column_mapping_delivery.py",
    "mapping_run/release_package_builder.py",
    "mapping_run/backend_authorization.py",
    "mapping_run/execution_intake.py",
    "mapping_run/silver_binding.py",
    "mapping_run/source_join.py",
    "mapping_run/notebook_bridge.py",
)

missing_resources = [
    name
    for name in required_resources
    if not (builtin_root / name).is_file()
]

if missing_resources:
    raise FileNotFoundError(
        "Missing mapping resources: "
        + ", ".join(missing_resources)
    )

resource_path = str(builtin_root)

if resource_path in sys.path:
    sys.path.remove(resource_path)

sys.path.insert(0, resource_path)

from mapping_run.notebook_bridge import run_job

pipeline_run_id = (
    (pipeline_run_id or "").strip()
    or f"notebook-{uuid.uuid4()}"
)

print(
    f"Mapping resources: PASS "
    f"({len(required_resources)}/{len(required_resources)})"
)

print("Mapping bridge import: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 4. Prepare the package or execute the claimed request
# Execution stores candidate and Quarantine rows only; PL_GOLD_LOAD loads Gold.

# CELL ********************

summary = run_job(
    spark,
    notebookutils,
    request_json=request_json,
    authorization_mode=authorization_mode,
    pipeline_run_id=pipeline_run_id,
    environment=environment,
    fixture_package_uri=fixture_package_uri,
    fixture_package_sha256=fixture_package_sha256,
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 5. 결과 반환

# CELL ********************

notebookutils.notebook.exit(
    json.dumps(
        summary,
        ensure_ascii=False,
        default=str,
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
