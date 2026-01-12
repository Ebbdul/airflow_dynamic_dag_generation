Module-level documentation: Dynamic DAG generation using dag-factory
===================================================================

Purpose
-------
This module demonstrates how to generate Apache Airflow DAGs dynamically using
the dag-factory library. Instead of hand-writing a Python DAG file for every
pipeline, dag-factory reads declarative job definitions (typically YAML or JSON)
and materializes Airflow DAG objects at import time.

This pattern enables:
- Centralized, human-readable pipeline configuration
- Rapid creation and maintenance of many similar DAGs
- Clear separation between orchestration logic (Airflow) and pipeline metadata


Compatibility
-------------
- Apache Airflow (version-compatible with dag-factory)
- dag-factory Python package installed in the Airflow environment

dag-factory does not create standalone DAG files and does not run independently.
It must execute inside an Airflow environment. Always verify the Airflow ↔
dag-factory compatibility matrix and pin versions accordingly.
- In order to use spark you must installed pyspark inside of airflow environment.


High-level workflow
-------------------
1. Define DAG metadata using YAML (manually or generated).
2. dag-factory parses configuration files during scheduler parse time.
3. Airflow discovers the generated DAG objects and schedules them normally.


Evolution of DAG configuration approach (CSV → YAML → DAGs)
-----------------------------------------------------------
Initially, DAG configurations were authored manually as YAML files. While this
worked well for a limited number of pipelines, maintenance became difficult as
the number of DAGs and tasks increased and metadata duplication grew.

To solve this, the design evolved to a **metadata-driven approach using CSV
files**, which are later transformed into YAML compatible with dag-factory.


### Metadata sources

**dag_master.csv**
- Stores DAG-level metadata:
  - dag_id
  - schedule_interval
  - start_date
  - default_args
  - owner, tags, environment flags, etc.

**dag_task_metadata.csv**
- Stores task-level metadata:
  - task_id
  - operator type
  - operator parameters
  - task dependencies (upstream / downstream)
  - task grouping (TaskGroups)
  - execution order and relationships


### YAML generation
A utility script, `generate_yml_from_csv.py`, reads the CSV metadata files and
programmatically generates YAML DAG definitions that strictly follow the
dag-factory schema.

These generated YAML files are consumed by dag-factory in exactly the same way
as manually written YAML files.


### Benefits of this approach
- Structured, tabular management of DAG and task metadata
- Easier bulk updates and validation
- Reduced duplication across DAGs
- Improved scalability for large numbers of similar pipelines
- Clear separation of metadata from execution logic


YAML coexistence and comparison
-------------------------------
Within the `yaml_dags/` directory:

- YAML files ending with `_bk.yaml` are **manually written (legacy) DAGs**
- All other YAML files are **auto-generated from CSV metadata**

Both formats are intentionally supported and loaded by dag-factory. This allows:
- Side-by-side comparison of manual vs generated DAGs
- Gradual migration from manual YAMLs to metadata-driven generation
- Validation that generated DAGs behave identically to hand-written ones


Future extensibility
--------------------
Although CSV is currently used as the metadata source, the same architecture can
be extended further:

- DAG and task metadata can be stored in a database
  (PostgreSQL, MySQL, Oracle, etc.)
- YAML files can be generated directly from database tables
- Enables centralized governance, UI-based DAG management, and stronger
  validation workflows

Regardless of the metadata source (YAML, CSV, or database), **dag-factory remains
the final DAG materialization layer**.


Recommended repository layout
-----------------------------
- dags/
    - dag_loader.py        -> loads YAMLs and invokes dag-factory
- python_files/
    - reusable Python logic / ETL jobs
- yaml_dags/
    - *_bk.yaml            -> manually written YAML DAGs
    - *.yaml               -> auto-generated YAML DAGs
- metadata/
    - dag_master.csv
    - dag_task_metadata.csv
    - generate_yml_from_csv.py


Architecture diagram
--------------------
The following diagram illustrates the full metadata-driven DAG generation flow:

    +----------------------+
    |  dag_master.csv      |
    |  (DAG metadata)      |
    +----------+-----------+
               |
               |
    +----------v-----------+
    | dag_task_metadata.csv|
    | (Task metadata)      |
    +----------+-----------+
               |
               |
    +----------v-----------+
    | generate_yml_from_   |
    | csv.py               |
    +----------+-----------+
               |
               |
    +----------v-----------+
    | yaml_dags/*.yaml     |
    | (dag-factory schema) |
    +----------+-----------+
               |
               |
    +----------v-----------+
    | dag-factory          |
    | (DAG materializer)   |
    +----------+-----------+
               |
               |
    +----------v-----------+
    | Apache Airflow       |
    | Scheduler & UI       |
    +----------------------+


Configuration file conventions
------------------------------
- Each top-level entry defines one or more DAGs
- Required fields typically include:
  - dag_id
  - schedule_interval
  - default_args
  - tasks
  - dependencies
- Operator parameters may include templated fields rendered by Airflow at runtime
- Validate YAML syntax and ensure referenced files and import paths exist


Best practices
--------------
- Keep configuration declarative; avoid complex logic in YAML
- Use consistent naming conventions for dag_id and task_id
- Centralize default_args per environment
- Version-control all metadata and YAML files
- Never store secrets in YAML; use Airflow Connections, Variables, or a secrets
  backend instead


Implementation notes
--------------------
- DAGs are generated at parse time; keep parsing lightweight
- Avoid network calls or heavy computation during DAG import
- Register generated DAGs in module globals for Airflow discovery
- Validate metadata before generation to avoid parse-time failures


Debugging and troubleshooting
-----------------------------
- Check scheduler and webserver logs for parse-time errors
- Ensure dag_ids are unique
- Confirm the dag_loader module is located in the DAGs folder
- Inspect rendered task parameters in the Airflow UI


Security considerations
-----------------------
- Do not embed credentials in YAML or CSV files
- Use Airflow Connections, Variables, or a secrets backend
- Prefer referencing well-tested Python callables by import path


Using Spark or external systems
-------------------------------
- Ensure required operators and Airflow connections are configured
- Reference Spark or external system settings correctly in YAML
- This repository includes examples that can be reused as templates


References
----------
- dag-factory documentation
- Apache Airflow documentation
- Airflow ↔ dag-factory compatibility matrix
