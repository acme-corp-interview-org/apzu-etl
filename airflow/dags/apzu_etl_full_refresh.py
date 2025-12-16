"""
APZU ETL Full Refresh DAG

This DAG orchestrates the complete ETL pipeline for the APZU data warehouse.
It replaces the legacy PETL YAML-based job orchestration (refresh-full.yml).

The pipeline consists of:
1. Upper Neno data refresh (extract from OpenMRS, transform with dbt)
2. Lower Neno data refresh (extract from OpenMRS, transform with dbt)
3. SQL Server sync (consolidate data from both regions)

Author: Devin AI
Date: 2024
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.models import Variable

# Default arguments for the DAG
default_args = {
    'owner': 'apzu-etl',
    'depends_on_past': False,
    'email': ['etl-alerts@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=4),
}

# DAG configuration
DAG_ID = 'apzu_etl_full_refresh'
SCHEDULE_INTERVAL = '@daily'  # Run daily at midnight
START_DATE = datetime(2024, 1, 1)

# Environment variables
DBT_PROJECT_DIR = Variable.get('dbt_project_dir', default_var='/opt/apzu-etl/dbt')
SPARK_JOBS_DIR = Variable.get('spark_jobs_dir', default_var='/opt/apzu-etl/spark/jobs')

# Database connection configurations
UPPER_NENO_CONFIG = {
    'key_prefix': 10,
    'source_db': 'upperNenoOpenmrs',
    'target_db': 'upperNenoReporting',
}

LOWER_NENO_CONFIG = {
    'key_prefix': 20,
    'source_db': 'lowerNenoOpenmrs',
    'target_db': 'lowerNenoReporting',
}


def create_dbt_run_command(target: str, key_prefix: int, models: str = None) -> str:
    """Generate dbt run command with appropriate parameters."""
    cmd = f"cd {DBT_PROJECT_DIR} && dbt run --target {target} --vars '{{\"key_prefix\": {key_prefix}}}'"
    if models:
        cmd += f" --select {models}"
    return cmd


def create_dbt_test_command(target: str) -> str:
    """Generate dbt test command."""
    return f"cd {DBT_PROJECT_DIR} && dbt test --target {target}"


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description='Full refresh of APZU ETL data warehouse',
    schedule_interval=SCHEDULE_INTERVAL,
    start_date=START_DATE,
    catchup=False,
    tags=['apzu', 'etl', 'dbt', 'spark'],
    max_active_runs=1,
) as dag:

    # Start task
    start = EmptyOperator(task_id='start')

    # =========================================================================
    # Upper Neno Data Refresh
    # Replaces: jobs/refresh-upper-neno.yml
    # =========================================================================
    with TaskGroup('upper_neno_refresh', tooltip='Refresh Upper Neno data') as upper_neno_group:
        
        # Run staging models (extract from OpenMRS)
        upper_neno_staging = BashOperator(
            task_id='run_staging_models',
            bash_command=create_dbt_run_command(
                target='upper_neno',
                key_prefix=UPPER_NENO_CONFIG['key_prefix'],
                models='staging'
            ),
        )

        # Run mart models (transform to warehouse tables)
        upper_neno_marts = BashOperator(
            task_id='run_mart_models',
            bash_command=create_dbt_run_command(
                target='upper_neno',
                key_prefix=UPPER_NENO_CONFIG['key_prefix'],
                models='marts'
            ),
        )

        # Run reporting models
        upper_neno_reporting = BashOperator(
            task_id='run_reporting_models',
            bash_command=create_dbt_run_command(
                target='upper_neno',
                key_prefix=UPPER_NENO_CONFIG['key_prefix'],
                models='reporting'
            ),
        )

        # Run dbt tests
        upper_neno_tests = BashOperator(
            task_id='run_tests',
            bash_command=create_dbt_test_command(target='upper_neno'),
        )

        upper_neno_staging >> upper_neno_marts >> upper_neno_reporting >> upper_neno_tests

    # =========================================================================
    # Lower Neno Data Refresh
    # Replaces: jobs/refresh-lower-neno.yml
    # =========================================================================
    with TaskGroup('lower_neno_refresh', tooltip='Refresh Lower Neno data') as lower_neno_group:
        
        # Run staging models (extract from OpenMRS)
        lower_neno_staging = BashOperator(
            task_id='run_staging_models',
            bash_command=create_dbt_run_command(
                target='lower_neno',
                key_prefix=LOWER_NENO_CONFIG['key_prefix'],
                models='staging'
            ),
        )

        # Run mart models (transform to warehouse tables)
        lower_neno_marts = BashOperator(
            task_id='run_mart_models',
            bash_command=create_dbt_run_command(
                target='lower_neno',
                key_prefix=LOWER_NENO_CONFIG['key_prefix'],
                models='marts'
            ),
        )

        # Run reporting models
        lower_neno_reporting = BashOperator(
            task_id='run_reporting_models',
            bash_command=create_dbt_run_command(
                target='lower_neno',
                key_prefix=LOWER_NENO_CONFIG['key_prefix'],
                models='reporting'
            ),
        )

        # Run dbt tests
        lower_neno_tests = BashOperator(
            task_id='run_tests',
            bash_command=create_dbt_test_command(target='lower_neno'),
        )

        lower_neno_staging >> lower_neno_marts >> lower_neno_reporting >> lower_neno_tests

    # =========================================================================
    # SQL Server Sync
    # Replaces: jobs/refresh-sqlserver.yml
    # =========================================================================
    with TaskGroup('sqlserver_sync', tooltip='Sync data to SQL Server') as sqlserver_group:
        
        # Spark job to sync all tables to SQL Server
        sync_to_sqlserver = SparkSubmitOperator(
            task_id='bulk_sync_tables',
            application=f'{SPARK_JOBS_DIR}/sqlserver_sync.py',
            name='apzu_sqlserver_sync',
            conf={
                'spark.jars': '/opt/spark/jars/mssql-jdbc-12.4.2.jre11.jar',
                'spark.driver.memory': '4g',
                'spark.executor.memory': '8g',
                'spark.executor.cores': '4',
            },
            application_args=[
                '--upper-neno-url', '{{ var.value.upper_neno_jdbc_url }}',
                '--lower-neno-url', '{{ var.value.lower_neno_jdbc_url }}',
                '--sqlserver-url', '{{ var.value.sqlserver_jdbc_url }}',
            ],
        )

    # =========================================================================
    # Data Quality Checks
    # =========================================================================
    with TaskGroup('data_quality', tooltip='Run data quality checks') as quality_group:
        
        # Row count validation
        validate_row_counts = BashOperator(
            task_id='validate_row_counts',
            bash_command=f'cd {DBT_PROJECT_DIR} && dbt test --select tag:row_count',
        )

        # Business logic validation
        validate_business_logic = BashOperator(
            task_id='validate_business_logic',
            bash_command=f'cd {DBT_PROJECT_DIR} && dbt test --select tag:business_logic',
        )

        [validate_row_counts, validate_business_logic]

    # End task
    end = EmptyOperator(task_id='end')

    # =========================================================================
    # Task Dependencies
    # =========================================================================
    # Upper and Lower Neno can run in parallel
    # SQL Server sync must wait for both to complete
    # Data quality checks run after SQL Server sync
    
    start >> [upper_neno_group, lower_neno_group] >> sqlserver_group >> quality_group >> end
