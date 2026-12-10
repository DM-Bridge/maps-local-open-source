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

# Cell 1. Target export parameters. The Gold load run to export is always named explicitly.
# This notebook writes CSV files and `mapping.target_export` only; it never writes Gold.

# PARAMETERS CELL ********************

pipeline_run_id = ""
customer_id = ""
batch_id = ""
gold_load_run_id = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 2. OneLake root 설정 로드, Built-in Resources 및 import

# CELL ********************

import json
import os
import sys
import uuid

from pathlib import Path

resource_base = notebookutils.nbResPath
if callable(resource_base):
    resource_base = resource_base()
resource_root = Path(resource_base)

# Same settings file as the mapping and Gold load notebooks; only the OneLake root is needed here.
primary = resource_root / "env" / "mapping_execution_dev.json"
fallback = resource_root / "builtin" / "env" / "mapping_execution_dev.json"
config_path = primary if primary.is_file() else fallback if fallback.is_file() else None
configuration = {}
if config_path is not None:
    with config_path.open("r", encoding="utf-8-sig") as config_file:
        configuration = json.load(config_file)
    if not isinstance(configuration, dict):
        raise RuntimeError("Mapping execution configuration must be a JSON object.")

onelake_root = configuration.get("MAPS_EXECUTION_ONELAKE_ROOT") or os.environ.get("MAPS_EXECUTION_ONELAKE_ROOT")
if not isinstance(onelake_root, str) or not onelake_root.strip():
    raise RuntimeError(
        "Missing key: MAPS_EXECUTION_ONELAKE_ROOT. Provide env/mapping_execution_dev.json "
        "or attach ENV_MAPS_AI_Dev."
    )
onelake_root = onelake_root.strip()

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
    "target_export/__init__.py",
    "target_export/export_config.py",
    "target_export/csv_format.py",
    "target_export/export_repository.py",
    "target_export/export_store.py",
    "target_export/export_pipeline.py",
]
missing_resources = [
    path for path in required_resources
    if not os.path.isfile(os.path.join(builtin_resource_root, path))
]
if missing_resources:
    raise FileNotFoundError("Target Export Built-in Resources가 누락되었습니다: " + ", ".join(missing_resources))
if builtin_resource_root in sys.path:
    sys.path.remove(builtin_resource_root)
sys.path.insert(0, builtin_resource_root)

from target_export.export_pipeline import require_complete, run_export_job

print("Target export import: PASS")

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

# Cell 4. Export the named Gold load run, one CSV per approved Target

# CELL ********************

summary = run_export_job(
    spark, notebookutils, customer_id=customer_id, batch_id=batch_id, gold_load_run_id=gold_load_run_id,
    pipeline_run_id=pipeline_run_id, root=onelake_root,
)
print(json.dumps(summary, ensure_ascii=False, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# Cell 5. 일부라도 실패하면 활동을 실패시키고(결과는 이미 기록됨), 성공이면 결과 반환

# CELL ********************

require_complete(summary)
notebookutils.notebook.exit(json.dumps(summary, ensure_ascii=False, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
