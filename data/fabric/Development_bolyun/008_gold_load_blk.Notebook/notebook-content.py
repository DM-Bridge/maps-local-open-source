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

# Cell 1. Gold load parameters. The mapping run to load is always named explicitly;
# request_json is the exact execution request that mapping run was made with.

# PARAMETERS CELL ********************

pipeline_run_id = ""
request_json = ""
mapping_run_id = ""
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

# Cell 2. 실행 설정 로드(SQL 모드), Built-in Resources 및 import

# CELL ********************

import json
import os
import re
import sys
import uuid

from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

resource_base = notebookutils.nbResPath
if callable(resource_base):
    resource_base = resource_base()
resource_root = Path(resource_base)

# Load non-secret settings before the Gold load bridge is imported or called (same settings file
# and checks as 007_mapping_run_blk). The client secret remains in Key Vault.
if authorization_mode == "SQL":
    required_keys = (
        "MAPS_EXECUTION_TENANT_ID",
        "MAPS_EXECUTION_CLIENT_ID",
        "MAPS_EXECUTION_API_CLIENT_ID",
        "MAPS_EXECUTION_KEY_VAULT_SECRET_NAME",
        "MAPS_EXECUTION_KEY_VAULT_URL",
        "MAPS_EXECUTION_API_URL",
        "MAPS_EXECUTION_ONELAKE_ROOT",
    )
    uuid_keys = set(required_keys[:3])
    uuid_pattern = r"[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"
    primary = resource_root / "env" / "mapping_execution_dev.json"
    fallback = resource_root / "builtin" / "env" / "mapping_execution_dev.json"

    config_path = primary if primary.is_file() else fallback if fallback.is_file() else None
    configuration = {}
    if config_path is not None:
        with config_path.open("r", encoding="utf-8-sig") as config_file:
            configuration = json.load(config_file)

        if not isinstance(configuration, dict):
            raise RuntimeError("Mapping execution configuration must be a JSON object.")
        if set(configuration) - set(required_keys):
            raise RuntimeError("Mapping execution configuration contains unsupported keys.")

    validated = {}
    missing = []
    invalid = []

    for key in required_keys:
        value = configuration.get(key)
        if value is None or (isinstance(value, str) and not value.strip()):
            value = os.environ.get(key)
        if value is None or (isinstance(value, str) and not value.strip()):
            missing.append(key)
            continue
        if not isinstance(value, str):
            invalid.append(key)
            continue
        value = value.strip()

        if key in uuid_keys:
            valid = bool(re.fullmatch(uuid_pattern, value)) and UUID(value).int != 0
            value = value.lower()
        elif key in ("MAPS_EXECUTION_KEY_VAULT_URL", "MAPS_EXECUTION_API_URL"):
            parsed = urlsplit(value)
            valid = bool(parsed.scheme == "https" and parsed.hostname
                         and not (parsed.username or parsed.password or parsed.query or parsed.fragment)
                         and parsed.path in ("", "/"))
        elif key == "MAPS_EXECUTION_ONELAKE_ROOT":
            parsed = urlsplit(value)
            valid = bool(parsed.scheme == "abfss" and parsed.hostname == "onelake.dfs.fabric.microsoft.com"
                         and parsed.username and parsed.path not in ("", "/")
                         and not (parsed.password or parsed.query or parsed.fragment))
        else:
            valid = bool(re.fullmatch(r"[A-Za-z0-9-]+", value))
        if not valid:
            invalid.append(key)
            continue
        validated[key] = value

    if missing or invalid:
        messages = []
        if config_path is None:
            messages.append(
                "Configuration file not found at env/mapping_execution_dev.json. "
                "Verify that ENV_MAPS_AI_Dev is attached."
            )
        if missing:
            messages.append("Missing keys: " + ", ".join(missing))
        if invalid:
            messages.append("Invalid keys: " + ", ".join(invalid))
        raise RuntimeError("Mapping execution configuration invalid. " + "; ".join(messages))

    os.environ.update(validated)
    print("Execution configuration: PASS (7/7)")

    if not notebookutils.fs.exists(os.environ["MAPS_EXECUTION_ONELAKE_ROOT"]):
        raise FileNotFoundError("OneLake execution root is unavailable.")
    print("OneLake execution root access: PASS")
else:
    print("SQL execution configuration not loaded for this mode.")

builtin_resource_root = os.path.join(resource_base, "builtin")
required_resources = [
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
]
missing_resources = [
    path for path in required_resources
    if not os.path.isfile(os.path.join(builtin_resource_root, path))
]
if missing_resources:
    raise FileNotFoundError("Gold Load Built-in Resources가 누락되었습니다: " + ", ".join(missing_resources))
if builtin_resource_root in sys.path:
    sys.path.remove(builtin_resource_root)
sys.path.insert(0, builtin_resource_root)

from mapping_run.notebook_bridge import run_gold_load_job

print("Gold load bridge import: PASS")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 3. Keep pipeline execution tracing.

# CELL ********************

pipeline_run_id = (pipeline_run_id or "").strip() or f"notebook-{uuid.uuid4()}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 4. Load the named mapping run's candidate rows into Gold

# CELL ********************

summary = run_gold_load_job(
    spark, notebookutils, request_json=request_json, mapping_run_id=mapping_run_id,
    authorization_mode=authorization_mode, pipeline_run_id=pipeline_run_id, environment=environment,
    fixture_package_uri=fixture_package_uri, fixture_package_sha256=fixture_package_sha256,
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 5. 결과 반환

# CELL ********************

notebookutils.notebook.exit(json.dumps(summary, ensure_ascii=False, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
