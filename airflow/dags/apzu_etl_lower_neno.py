"""
APZU ETL Lower Neno DAG

This DAG handles the ETL pipeline for Lower Neno region,
replacing the legacy Pentaho/PETL refresh-lower-neno.yml job.

The pipeline:
1. Creates/recreates the warehouse schema
2. Loads data from OpenMRS to staging tables
3. Runs dbt transformations to populate warehouse tables
4. Runs Spark jobs for heavy data processing
5. Creates derived tables
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

REGION = "lower_neno"
KEY_PREFIX = 20
OPENMRS_CONN_ID = "lower_neno_openmrs"
REPORTING_CONN_ID = "lower_neno_reporting"

default_args = {
    "owner": "apzu-etl",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}

with DAG(
    dag_id="apzu_etl_lower_neno",
    default_args=default_args,
    description="ETL pipeline for Lower Neno region - replaces refresh-lower-neno.yml",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["apzu", "etl", "lower-neno"],
    doc_md=__doc__,
    params={
        "key_prefix": KEY_PREFIX,
        "region": REGION,
    },
) as dag:

    start = EmptyOperator(task_id="start")

    with TaskGroup(group_id="schema_setup") as schema_setup:
        create_omrs_schema = BashOperator(
            task_id="create_omrs_schema",
            bash_command=(
                "cd {{ var.value.dbt_project_dir }} && "
                "dbt run-operation create_omrs_schema "
                "--args '{region: lower_neno}' "
                "--target {{ params.region }}"
            ),
        )

        create_mw_schema = BashOperator(
            task_id="create_mw_schema",
            bash_command=(
                "cd {{ var.value.dbt_project_dir }} && "
                "dbt run-operation create_mw_schema "
                "--args '{region: lower_neno}' "
                "--target {{ params.region }}"
            ),
        )

        create_omrs_schema >> create_mw_schema

    with TaskGroup(group_id="load_from_openmrs") as load_from_openmrs:
        load_openmrs_patients = SparkSubmitOperator(
            task_id="load_openmrs_patients",
            application="{{ var.value.spark_jobs_dir }}/load_openmrs_data.py",
            conn_id="spark_default",
            application_args=[
                "--source-conn", OPENMRS_CONN_ID,
                "--target-conn", REPORTING_CONN_ID,
                "--table", "omrs_patient",
                "--key-prefix", str(KEY_PREFIX),
            ],
            conf={
                "spark.executor.memory": "2g",
                "spark.driver.memory": "1g",
            },
        )

        load_openmrs_encounters = SparkSubmitOperator(
            task_id="load_openmrs_encounters",
            application="{{ var.value.spark_jobs_dir }}/load_openmrs_data.py",
            conn_id="spark_default",
            application_args=[
                "--source-conn", OPENMRS_CONN_ID,
                "--target-conn", REPORTING_CONN_ID,
                "--table", "omrs_encounter",
                "--key-prefix", str(KEY_PREFIX),
            ],
            conf={
                "spark.executor.memory": "2g",
                "spark.driver.memory": "1g",
            },
        )

        load_openmrs_obs = SparkSubmitOperator(
            task_id="load_openmrs_obs",
            application="{{ var.value.spark_jobs_dir }}/load_openmrs_data.py",
            conn_id="spark_default",
            application_args=[
                "--source-conn", OPENMRS_CONN_ID,
                "--target-conn", REPORTING_CONN_ID,
                "--table", "omrs_obs",
                "--key-prefix", str(KEY_PREFIX),
            ],
            conf={
                "spark.executor.memory": "4g",
                "spark.driver.memory": "2g",
            },
        )

        load_openmrs_identifiers = SparkSubmitOperator(
            task_id="load_openmrs_identifiers",
            application="{{ var.value.spark_jobs_dir }}/load_openmrs_data.py",
            conn_id="spark_default",
            application_args=[
                "--source-conn", OPENMRS_CONN_ID,
                "--target-conn", REPORTING_CONN_ID,
                "--table", "omrs_patient_identifier",
                "--key-prefix", str(KEY_PREFIX),
            ],
            conf={
                "spark.executor.memory": "2g",
                "spark.driver.memory": "1g",
            },
        )

        [load_openmrs_patients, load_openmrs_encounters, load_openmrs_obs, load_openmrs_identifiers]

    with TaskGroup(group_id="dbt_transformations") as dbt_transformations:
        dbt_staging = BashOperator(
            task_id="dbt_run_staging",
            bash_command=(
                "cd {{ var.value.dbt_project_dir }} && "
                "dbt run --select staging --target {{ params.region }}"
            ),
        )

        dbt_intermediate = BashOperator(
            task_id="dbt_run_intermediate",
            bash_command=(
                "cd {{ var.value.dbt_project_dir }} && "
                "dbt run --select intermediate --target {{ params.region }}"
            ),
        )

        dbt_marts = BashOperator(
            task_id="dbt_run_marts",
            bash_command=(
                "cd {{ var.value.dbt_project_dir }} && "
                "dbt run --select marts --target {{ params.region }}"
            ),
        )

        dbt_staging >> dbt_intermediate >> dbt_marts

    with TaskGroup(group_id="spark_transformations") as spark_transformations:
        transform_patients = SparkSubmitOperator(
            task_id="transform_patients",
            application="{{ var.value.spark_jobs_dir }}/transform_mw_patient.py",
            conn_id="spark_default",
            application_args=[
                "--conn", REPORTING_CONN_ID,
                "--key-prefix", str(KEY_PREFIX),
            ],
            conf={
                "spark.executor.memory": "2g",
                "spark.driver.memory": "1g",
            },
        )

        transform_art_followup = SparkSubmitOperator(
            task_id="transform_art_followup",
            application="{{ var.value.spark_jobs_dir }}/transform_mw_art_followup.py",
            conn_id="spark_default",
            application_args=[
                "--conn", REPORTING_CONN_ID,
                "--key-prefix", str(KEY_PREFIX),
            ],
            conf={
                "spark.executor.memory": "4g",
                "spark.driver.memory": "2g",
            },
        )

        transform_eid = SparkSubmitOperator(
            task_id="transform_eid",
            application="{{ var.value.spark_jobs_dir }}/transform_mw_eid.py",
            conn_id="spark_default",
            application_args=[
                "--conn", REPORTING_CONN_ID,
                "--key-prefix", str(KEY_PREFIX),
            ],
            conf={
                "spark.executor.memory": "2g",
                "spark.driver.memory": "1g",
            },
        )

        transform_ncd = SparkSubmitOperator(
            task_id="transform_ncd",
            application="{{ var.value.spark_jobs_dir }}/transform_mw_ncd.py",
            conn_id="spark_default",
            application_args=[
                "--conn", REPORTING_CONN_ID,
                "--key-prefix", str(KEY_PREFIX),
            ],
            conf={
                "spark.executor.memory": "2g",
                "spark.driver.memory": "1g",
            },
        )

        [transform_patients, transform_art_followup, transform_eid, transform_ncd]

    with TaskGroup(group_id="derived_tables") as derived_tables:
        create_derived_tables = BashOperator(
            task_id="create_derived_tables",
            bash_command=(
                "cd {{ var.value.dbt_project_dir }} && "
                "dbt run --select tag:derived --target {{ params.region }}"
            ),
        )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "cd {{ var.value.dbt_project_dir }} && "
            "dbt test --target {{ params.region }}"
        ),
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    start >> schema_setup >> load_from_openmrs >> dbt_transformations >> spark_transformations >> derived_tables >> dbt_test >> end
