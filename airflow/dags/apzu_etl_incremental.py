"""
APZU ETL Incremental Refresh DAG

This DAG handles incremental updates to the data warehouse.
It runs more frequently than the full refresh and only processes
new or changed records.

Author: Devin AI
Date: 2024
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable
from airflow.sensors.external_task import ExternalTaskSensor

# Default arguments for the DAG
default_args = {
    'owner': 'apzu-etl',
    'depends_on_past': False,
    'email': ['etl-alerts@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
    'execution_timeout': timedelta(hours=1),
}

# DAG configuration
DAG_ID = 'apzu_etl_incremental'
SCHEDULE_INTERVAL = '0 */4 * * *'  # Run every 4 hours
START_DATE = datetime(2024, 1, 1)

# Environment variables
DBT_PROJECT_DIR = Variable.get('dbt_project_dir', default_var='/opt/apzu-etl/dbt')


def create_dbt_run_incremental_command(target: str, key_prefix: int, models: str) -> str:
    """Generate dbt run command for incremental models."""
    return f"""
    cd {DBT_PROJECT_DIR} && dbt run \
        --target {target} \
        --vars '{{"key_prefix": {key_prefix}, "is_incremental": true}}' \
        --select {models}
    """


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description='Incremental refresh of APZU ETL data warehouse',
    schedule_interval=SCHEDULE_INTERVAL,
    start_date=START_DATE,
    catchup=False,
    tags=['apzu', 'etl', 'dbt', 'incremental'],
    max_active_runs=1,
) as dag:

    # Start task
    start = EmptyOperator(task_id='start')

    # Wait for full refresh to complete if running
    wait_for_full_refresh = ExternalTaskSensor(
        task_id='wait_for_full_refresh',
        external_dag_id='apzu_etl_full_refresh',
        external_task_id='end',
        mode='reschedule',
        timeout=300,
        poke_interval=30,
        soft_fail=True,  # Don't fail if full refresh hasn't run
    )

    # =========================================================================
    # Upper Neno Incremental Refresh
    # =========================================================================
    with TaskGroup('upper_neno_incremental', tooltip='Incremental refresh Upper Neno') as upper_neno_group:
        
        # Incremental staging models
        upper_neno_staging = BashOperator(
            task_id='run_incremental_staging',
            bash_command=create_dbt_run_incremental_command(
                target='upper_neno',
                key_prefix=10,
                models='staging.incremental'
            ),
        )

        # Incremental mart models
        upper_neno_marts = BashOperator(
            task_id='run_incremental_marts',
            bash_command=create_dbt_run_incremental_command(
                target='upper_neno',
                key_prefix=10,
                models='marts.incremental'
            ),
        )

        upper_neno_staging >> upper_neno_marts

    # =========================================================================
    # Lower Neno Incremental Refresh
    # =========================================================================
    with TaskGroup('lower_neno_incremental', tooltip='Incremental refresh Lower Neno') as lower_neno_group:
        
        # Incremental staging models
        lower_neno_staging = BashOperator(
            task_id='run_incremental_staging',
            bash_command=create_dbt_run_incremental_command(
                target='lower_neno',
                key_prefix=20,
                models='staging.incremental'
            ),
        )

        # Incremental mart models
        lower_neno_marts = BashOperator(
            task_id='run_incremental_marts',
            bash_command=create_dbt_run_incremental_command(
                target='lower_neno',
                key_prefix=20,
                models='marts.incremental'
            ),
        )

        lower_neno_staging >> lower_neno_marts

    # End task
    end = EmptyOperator(task_id='end')

    # Task dependencies
    start >> wait_for_full_refresh >> [upper_neno_group, lower_neno_group] >> end
