"""
Airflow DAG: load_from_openmrs

Translates the Pentaho/Kettle job load-from-openmrs.kjb into an Airflow DAG
that orchestrates dbt models for loading data from OpenMRS into the warehouse.

Original Kettle job flow:
  START -> Load Configuration -> Load Reference Data -> [parallel import tasks]

The DAG structure:
  1. Load reference/lookup tables (all in parallel via dbt tag:reference)
  2. After reference data loads, run import tasks in parallel:
     - omrs_patient
     - omrs_patient_identifier
     - omrs_relationship
     - omrs_encounter_provider -> omrs_encounter (sequential dependency)
     - omrs_visit
     - omrs_obs + omrs_obs_group
     - omrs_program_enrollment
     - omrs_program_state
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# Default dbt project directory - override via Airflow Variables or environment
DBT_PROJECT_DIR = "{{ var.value.get('dbt_project_dir', '/opt/dbt/openmrs_warehouse') }}"
DBT_PROFILES_DIR = "{{ var.value.get('dbt_profiles_dir', '~/.dbt') }}"

DBT_BASE_CMD = f"cd {DBT_PROJECT_DIR} && dbt"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="load_from_openmrs",
    default_args=default_args,
    description="Load data from OpenMRS into the warehouse using dbt transformations",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["openmrs", "etl", "dbt"],
) as dag:

    # -------------------------------------------------------------------------
    # Step 1: Load reference/lookup tables (replaces load-reference-data.kjb)
    # All lookup tables run in parallel within a single dbt invocation
    # -------------------------------------------------------------------------
    load_reference_data = BashOperator(
        task_id="load_reference_data",
        bash_command=f"{DBT_BASE_CMD} run --select tag:reference",
    )

    # -------------------------------------------------------------------------
    # Step 2: Import tasks (run in parallel after reference data loads)
    # Each task runs the staging + marts models for a specific entity
    # -------------------------------------------------------------------------

    load_patient = BashOperator(
        task_id="load_patient",
        bash_command=(
            f"{DBT_BASE_CMD} run --select "
            "stg_openmrs__patient "
            "stg_openmrs__person_address "
            "stg_openmrs__person_attributes "
            "stg_openmrs__preferred_identifier "
            "stg_openmrs__person_name "
            "omrs_patient"
        ),
    )

    load_patient_identifier = BashOperator(
        task_id="load_patient_identifier",
        bash_command=(
            f"{DBT_BASE_CMD} run --select "
            "stg_openmrs__patient_identifier "
            "omrs_patient_identifier"
        ),
    )

    load_relationship = BashOperator(
        task_id="load_relationship",
        bash_command=(
            f"{DBT_BASE_CMD} run --select "
            "stg_openmrs__relationship_a "
            "stg_openmrs__relationship_b "
            "omrs_relationship"
        ),
    )

    load_encounter_provider = BashOperator(
        task_id="load_encounter_provider",
        bash_command=(
            f"{DBT_BASE_CMD} run --select "
            "stg_openmrs__encounter_provider "
            "omrs_encounter_provider"
        ),
    )

    load_encounter = BashOperator(
        task_id="load_encounter",
        bash_command=(
            f"{DBT_BASE_CMD} run --select "
            "stg_openmrs__encounter "
            "omrs_encounter"
        ),
    )

    load_visit = BashOperator(
        task_id="load_visit",
        bash_command=(
            f"{DBT_BASE_CMD} run --select "
            "stg_openmrs__visit "
            "omrs_visit"
        ),
    )

    load_obs = BashOperator(
        task_id="load_obs",
        bash_command=(
            f"{DBT_BASE_CMD} run --select "
            "stg_openmrs__obs "
            "stg_openmrs__obs_group "
            "omrs_obs "
            "omrs_obs_group"
        ),
    )

    load_program_enrollment = BashOperator(
        task_id="load_program_enrollment",
        bash_command=(
            f"{DBT_BASE_CMD} run --select "
            "stg_openmrs__program_enrollment "
            "omrs_program_enrollment"
        ),
    )

    load_program_state = BashOperator(
        task_id="load_program_state",
        bash_command=(
            f"{DBT_BASE_CMD} run --select "
            "stg_openmrs__program_state "
            "omrs_program_state"
        ),
    )

    # -------------------------------------------------------------------------
    # Task dependencies (mirrors Kettle job hops)
    # -------------------------------------------------------------------------

    # All import tasks depend on reference data being loaded first
    load_reference_data >> [
        load_patient,
        load_patient_identifier,
        load_relationship,
        load_encounter_provider,
        load_visit,
        load_obs,
        load_program_enrollment,
        load_program_state,
    ]

    # Encounter table depends on encounter provider table
    # (mirrors the Kettle hop: Load Encounter Provider Table -> Load Encounter Table)
    load_encounter_provider >> load_encounter
