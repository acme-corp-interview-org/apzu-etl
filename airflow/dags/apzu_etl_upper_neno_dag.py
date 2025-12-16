"""
APZU ETL Upper Neno Refresh DAG

This DAG replaces the legacy PETL refresh-upper-neno.yml job pipeline.
It performs ETL from Upper Neno OpenMRS database into Upper Neno MySQL warehouse.

Pipeline Steps:
1. Execute Pentaho pipeline (now dbt models) for data transformation
2. Refresh derived MySQL data tables
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.utils.task_group import TaskGroup


default_args = {
    "owner": "apzu-etl",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=4),
}

KEY_PREFIX = 10
REGION = "upper_neno"
DBT_PROJECT_DIR = "/opt/apzu-etl/dbt"
DBT_PROFILES_DIR = "/opt/apzu-etl/dbt"


def log_refresh_start(**context):
    """Log the start of Upper Neno refresh."""
    execution_date = context["execution_date"]
    print(f"Starting Upper Neno ETL Refresh at {execution_date}")
    print(f"Key Prefix: {KEY_PREFIX}")
    print(f"Region: {REGION}")


def log_refresh_complete(**context):
    """Log the completion of Upper Neno refresh."""
    print(f"Upper Neno ETL Refresh completed at {datetime.now()}")


with DAG(
    dag_id="apzu_etl_upper_neno",
    default_args=default_args,
    description="Upper Neno ETL refresh - replaces refresh-upper-neno.yml",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["apzu", "etl", "upper-neno"],
    max_active_runs=1,
    doc_md="""
    ## APZU ETL Upper Neno Refresh DAG
    
    This DAG performs ETL from Upper Neno OpenMRS database into the Upper Neno MySQL warehouse.
    It replaces the legacy PETL `refresh-upper-neno.yml` job pipeline.
    
    ### Pipeline Steps:
    1. **Create Schema**: Recreate warehouse schema (tables, functions, procedures)
    2. **Load OpenMRS Data**: Extract data from OpenMRS source tables
    3. **Transform Data**: Run dbt models to transform data into warehouse tables
    4. **Create Derived Tables**: Generate derived/aggregated tables
    
    ### Configuration:
    - Key Prefix: 10 (for Upper Neno)
    - Source: upperNenoOpenmrs
    - Target: upperNenoReporting
    """,
) as dag:

    start_refresh = PythonOperator(
        task_id="start_refresh",
        python_callable=log_refresh_start,
        provide_context=True,
    )

    with TaskGroup(group_id="create_schema") as create_schema_group:
        run_dbt_schema = BashOperator(
            task_id="run_dbt_schema",
            bash_command=f"""
                cd {DBT_PROJECT_DIR} && \
                dbt run-operation create_schema \
                    --profiles-dir {DBT_PROFILES_DIR} \
                    --target {REGION} \
                    --vars '{{"key_prefix": {KEY_PREFIX}}}'
            """,
        )

    with TaskGroup(group_id="load_openmrs_data") as load_openmrs_group:
        run_dbt_staging = BashOperator(
            task_id="run_dbt_staging",
            bash_command=f"""
                cd {DBT_PROJECT_DIR} && \
                dbt run \
                    --profiles-dir {DBT_PROFILES_DIR} \
                    --target {REGION} \
                    --select staging.* \
                    --vars '{{"key_prefix": {KEY_PREFIX}}}'
            """,
        )

    with TaskGroup(group_id="transform_data") as transform_group:
        run_dbt_intermediate = BashOperator(
            task_id="run_dbt_intermediate",
            bash_command=f"""
                cd {DBT_PROJECT_DIR} && \
                dbt run \
                    --profiles-dir {DBT_PROFILES_DIR} \
                    --target {REGION} \
                    --select intermediate.* \
                    --vars '{{"key_prefix": {KEY_PREFIX}}}'
            """,
        )

        run_dbt_marts = BashOperator(
            task_id="run_dbt_marts",
            bash_command=f"""
                cd {DBT_PROJECT_DIR} && \
                dbt run \
                    --profiles-dir {DBT_PROFILES_DIR} \
                    --target {REGION} \
                    --select marts.* \
                    --vars '{{"key_prefix": {KEY_PREFIX}}}'
            """,
        )

        run_dbt_intermediate >> run_dbt_marts

    with TaskGroup(group_id="create_derived_tables") as derived_group:
        run_dbt_derived = BashOperator(
            task_id="run_dbt_derived",
            bash_command=f"""
                cd {DBT_PROJECT_DIR} && \
                dbt run \
                    --profiles-dir {DBT_PROFILES_DIR} \
                    --target {REGION} \
                    --select derived.* \
                    --vars '{{"key_prefix": {KEY_PREFIX}}}'
            """,
        )

    run_dbt_tests = BashOperator(
        task_id="run_dbt_tests",
        bash_command=f"""
            cd {DBT_PROJECT_DIR} && \
            dbt test \
                --profiles-dir {DBT_PROFILES_DIR} \
                --target {REGION} \
                --vars '{{"key_prefix": {KEY_PREFIX}}}'
        """,
    )

    complete_refresh = PythonOperator(
        task_id="complete_refresh",
        python_callable=log_refresh_complete,
        provide_context=True,
    )

    (
        start_refresh
        >> create_schema_group
        >> load_openmrs_group
        >> transform_group
        >> derived_group
        >> run_dbt_tests
        >> complete_refresh
    )
