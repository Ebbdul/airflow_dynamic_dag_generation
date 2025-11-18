"""
Module-level documentation: Dynamic DAG generation using dag-factory

Purpose
-------
This file demonstrates how to generate Apache Airflow DAGs dynamically using the
dag-factory library. Instead of hand-writing a Python DAG for every pipeline,
dag-factory reads declarative job definitions (typically YAML/JSON) and
materializes Airflow DAG objects at import time. This pattern enables:
- Centralized, human-readable pipeline configuration files
- Rapid creation and maintenance of many similar DAGs
- Separation between orchestration logic (Airflow) and pipeline definitions

Compatibility
-------------
- Ensure compatible versions of both Apache Airflow and dag-factory before use.
    dag-factory does not create standalone DAG files and will not work by itself;
    it must run inside an Airflow environment. Verify the package matrix for your
    Airflow release and pin dag-factory to a compatible version.

High-level workflow
-------------------
1. Store DAG definitions in one or more configuration files (YAML/JSON).
        Each definition captures metadata such as dag_id, schedule_interval,
        default_args, tasks and their dependencies, and any operator-specific
        parameters or templates.
2. Use dag-factory to parse the configuration and generate Airflow DAG
        instances programmatically during the scheduler parse phase.
3. Airflow discovers the generated DAG objects and schedules/runs them as usual.

Recommended repository layout
-----------------------------
- dags/             -> contain dag loader .py file that uses dag-factory to load dags in memory.
- python_files/     -> python code, ETL Jobs.
- yaml_dags/        -> YAML/JSON configuration files that describe DAGs

Requirements
------------
- Apache Airflow (compatible version)
- dag-factory Python package installed in the Airflow environment
- Access to the configuration files at DAG parse time (local files, S3/GCS,
    or mounted volume depending on deployment)

Configuration file conventions
------------------------------
- Each top-level entry defines one or more DAGs (map keyed by logical name or dag_id).
- Include required fields such as:
    - dag_id: unique identifier for the DAG
    - schedule_interval: cron expression or preset (e.g., "@daily")
    - default_args: dict with owner, start_date, retries, retry_delay, etc.
    - tasks: list/dict describing tasks; each task entry includes an id/type and
         operator-specific parameters (bash_command, python_callable path, etc.)
    - dependencies: a simple representation of upstream/downstream relationships
- You may include templated fields that dag-factory or Airflow will render
    at runtime (Jinja templates in operator params).
- Validate YAML/JSON syntax and ensure file paths and import paths referenced
    in the config (python callables, scripts, templates) exist in the repository.

Best practices
--------------
- Keep configuration simple and declarative. Reserve complex logic for
    reusable operator wrappers or lightweight Python callables referenced by name.
- Use consistent naming conventions for dag_id and task_ids to improve observability.
- Define a small set of standard default_args per environment (prod/staging/dev)
    and reference them from DAG configs to avoid duplication.
- Validate YAML/JSON syntax and semantic constraints (required fields) before
    placing files in the DAGs folder or parsing them with dag-factory.
- Use version control for config files and follow a review process for changes.
- Avoid embedding secrets in YAML — use Airflow Connections, Variables, or a
    secrets backend.

Implementation notes
--------------------
- Parse-time side effects: dag-factory builds DAG objects during module import.
    Keep parse-time work lightweight and avoid network calls or heavy computation.
- Import location: place the module that invokes dag-factory in Airflow's DAGs
    folder (or import it from a file in that folder) so the scheduler can discover the DAGs.
- Repository setup: create a dag_loader module that reads YAMLs from yaml_dags/,
    invokes dag-factory to materialize DAGs into memory, and registers them in
    module globals so Airflow can discover them automatically.
- If reading configs from remote storage, fetch them quickly and cache results;
    consider a periodic sync to local storage instead of remote access during parsing.
- To customize generation behavior, pass appropriate parameters to dag-factory
    (e.g., base_operators, extra_params, task_factory hooks) or wrap dag creation
    logic in helper utilities.
- Ensure the YAML format is exact and every referenced file/path/import is valid.
    Incorrect paths, missing callables, or malformed YAML will cause parse-time failures.

Debugging and troubleshooting
-----------------------------
- If DAGs do not appear in the Airflow UI:
    - Check scheduler and webserver logs for parse-time exceptions.
    - Validate the format of config files and ensure dag_ids are unique.
    - Confirm the module that invokes dag-factory is present in the DAGs folder.
- If tasks fail with unexpected parameters:
    - Inspect rendered task params in the Airflow task instance view.
    - Ensure templating variables are available and valid at runtime.
- For intermittent parse-time errors, run a local parse using the same Python
    environment to reproduce and iterate more quickly.

Security considerations
-----------------------
- Avoid embedding secrets (credentials, keys) directly in DAG config files.
    Use Airflow Connections, Variables (with appropriate RBAC), or a secrets
    backend (e.g., HashiCorp Vault, AWS Secrets Manager) and reference them at
    runtime.
- Limit the use of dynamic Python code execution from config files. Prefer
    referencing well-tested callables by import path.

Extensibility
-------------
- Compose operator configurations by referencing shared templates or
    parameter blocks to reduce duplication.
- Create helper factories or wrapper functions for common operator patterns
    (e.g., data extraction, transformation, load tasks) and reference them in
    the generated DAG definitions.
- Add custom validation steps prior to DAG generation to enforce organization
    policies (SLA settings, retry behavior, labeling).

Using Spark or external systems
-------------------------------
- If your DAGs invoke Spark (or other external systems), ensure required
    operators and connection details are configured in Airflow and referenced
    correctly in your YAML. This repository includes an example showing how to
    call Spark from Airflow; use it as a template to connect and test.

Example (conceptual)
--------------------
- A single YAML file lists multiple DAGs; each entry includes dag_id,
    schedule_interval, default_args and a tasks section describing the DAG graph.
- The dag_loader module loads the YAML, passes it to dag-factory, and registers
    the returned DAGs in the module globals so Airflow can discover them.

References
----------
- dag-factory documentation: consult the package docs for exact YAML schema,
    supported operator attributes and extension points.
- Apache Airflow docs: for operator behavior, templating and runtime configuration.
- Check compatibility notes for your Airflow release before deploying.