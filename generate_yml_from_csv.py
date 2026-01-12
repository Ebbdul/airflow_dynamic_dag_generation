import pandas as pd
import yaml
from datetime import datetime
import os
import ast  # for safely evaluating list strings

# === FOLDERS ===
METADATA_FOLDER = "./metadata/"
OUTPUT_FOLDER = "./yaml_dags/"

MASTER_CSV = os.path.join(METADATA_FOLDER, "dag_master.csv")
TASKS_CSV = os.path.join(METADATA_FOLDER, "dag_task_metadata.csv")

# ================= HELPERS =================
def safe(value):
    """Convert empty or NaN to None."""
    if pd.isna(value) or value == "":
        return None
    return value

def convert_start_date(date_str):
    """Convert MM/DD/YYYY → YYYY-MM-DD."""
    if pd.isna(date_str) or date_str == "":
        return None
    try:
        dt = datetime.strptime(date_str, "%m/%d/%Y")
        return dt.strftime("%Y-%m-%d")
    except:
        return date_str

def get_unique_filename(path):
    if not os.path.exists(path):
        return path
    base, ext = os.path.splitext(path)
    counter = 1
    while True:
        new = f"{base}_{counter}{ext}"
        if not os.path.exists(new):
            return new
        counter += 1

def make_tags_list(val):
    """Dag-Factory requires list type for tags."""
    if pd.isna(val) or val is None or val == "":
        return []
    return [x.strip() for x in str(val).split(",") if x.strip()]

# ================= QUOTED STRINGS =================
class QuotedString(str):
    pass

def quoted_str_representer(dumper, data):
    return dumper.represent_scalar("tag:yaml.org,2002:str", data, style='"')

yaml.add_representer(QuotedString, quoted_str_representer)

def q(value):
    """Quote only string values."""
    if isinstance(value, str):
        return QuotedString(value)
    return value

# ================= MAIN =================
def main():
    os.makedirs(OUTPUT_FOLDER, exist_ok=True)
    master_df = pd.read_csv(MASTER_CSV)
    tasks_df = pd.read_csv(TASKS_CSV)
    dag_ids = master_df["dag_id"].unique()

    for dag_id in dag_ids:
        dag_meta = master_df[master_df["dag_id"] == dag_id].iloc[0]
        dag_tasks = tasks_df[tasks_df["dag_id"] == dag_id]

        dag_yaml = {
            dag_id: {
                "default_args": {
                    "owner": q(safe(dag_meta["owner"])),
                    "start_date": q(convert_start_date(safe(dag_meta["start_date"]))),
                    "email": q(safe(dag_meta["default_email"])),
                    "retries": int(dag_meta["retries"]) if safe(dag_meta["retries"]) else 0,
                    # retry_delay removed
                },
                "schedule_interval": q(safe(dag_meta["schedule_interval"])),
                "catchup": bool(dag_meta["catchup"]) if safe(dag_meta["catchup"]) else False,
                "description": q(safe(dag_meta["description"])),
                "tags": make_tags_list(dag_meta["tags"]),
                "is_active": bool(dag_meta["is_active"]) if safe(dag_meta["is_active"]) else True,
                "task_groups": {},
                "tasks": {},
                "dependencies": {},
            }
        }

        # --- TASK GROUPS ---
        task_groups = dag_tasks["task_group_name"].dropna().unique()
        for tg in task_groups:
            tooltip = dag_tasks.loc[
                dag_tasks["task_group_name"] == tg, "task_group_tooltip"
            ].iloc[0]
            dag_yaml[dag_id]["task_groups"][tg] = {"tooltip": q(safe(tooltip))}

        # --- TASKS ---
        for _, row in dag_tasks.iterrows():
            task_id = row["task_id"]
            task_def = {"operator": q(safe(row["operator"]))}

            optionals = [
                "python_callable_name",
                "python_callable_file",
                "bash_command",
                "spark_app_file",
                "op_args",
                "task_group_name",
                "condition_callable",
            ]
            for key in optionals:
                val = safe(row.get(key))
                if val:
                    # Properly handle op_args as a list
                    if key == "op_args":
                        try:
                            # If stored as string list in CSV, convert to actual list
                            task_def[key] = ast.literal_eval(val) if isinstance(val, str) else val
                        except Exception:
                            task_def[key] = [val]  # fallback to single-element list
                    else:
                        task_def[key] = q(val)

            downstream = safe(row.get("downstream"))
            if downstream:
                dag_yaml[dag_id]["dependencies"][task_id] = [
                    x.strip() for x in downstream.split(",") if x.strip()
                ]

            dag_yaml[dag_id]["tasks"][task_id] = task_def

        # --- WRITE YAML ---
        out_path = get_unique_filename(os.path.join(OUTPUT_FOLDER, f"{dag_id}.yaml"))
        with open(out_path, "w") as f:
            yaml.dump(dag_yaml, f, sort_keys=False, default_flow_style=False)
        print(f"Generated YAML: {out_path}")

if __name__ == "__main__":
    main()
