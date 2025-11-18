import os
import sys
import dagfactory

YAML_DAGS_DIR = "/opt/airflow/yaml_dags"
print(f"📂 Loading DAGs from: {YAML_DAGS_DIR}")

# Pass globals() so DAGs are added here
dagfactory.load_yaml_dags(dags_folder=YAML_DAGS_DIR, globals_dict=globals())

# DAGs are now in globals()
loaded_dags = [k for k, v in globals().items() if hasattr(v, "dag_id")]
if not loaded_dags:
    print("❌ No DAGs loaded — check YAML format or import paths.")
else:
    print(f"✅ Successfully loaded DAGs: {loaded_dags}")

