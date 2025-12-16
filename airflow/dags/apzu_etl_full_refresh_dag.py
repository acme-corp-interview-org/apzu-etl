"""
APZU ETL Full Refresh DAG

This DAG replaces the legacy PETL refresh-full.yml job pipeline.
It orchestrates the complete ETL process:
1. Refresh Upper Neno data
2. Refresh Lower Neno data
3. Sync to SQL Server consolidated reporting

Schedule: Can be configured via Airflow UI or environment variables
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule


default_args = {
    "owner": "apzu-etl",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=6),
}


def log_pipeline_start(**context):
    """Log the start of the full refresh pipeline."""
    execution_date = context["execution_date"]
    print(f"Starting APZU ETL Full Refresh Pipeline at {execution_date}")
    print("This pipeline will refresh Upper Neno, Lower Neno, and SQL Server data")


def log_pipeline_complete(**context):
    """Log the completion of the full refresh pipeline."""
    execution_date = context["execution_date"]
    print(f"APZU ETL Full Refresh Pipeline completed at {datetime.now()}")
    print(f"Execution date: {execution_date}")


with DAG(
    dag_id="apzu_etl_full_refresh",
    default_args=default_args,
    description="Full refresh of APZU ETL data warehouse - replaces refresh-full.yml",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["apzu", "etl", "full-refresh"],
    max_active_runs=1,
    doc_md="""
    ## APZU ETL Full Refresh DAG
    
    This DAG orchestrates the complete ETL refresh process for the APZU data warehouse.
    It replaces the legacy PETL `refresh-full.yml` job pipeline.
    
    ### Pipeline Steps:
    1. **Upper Neno Refresh**: ETL from Upper Neno OpenMRS to Upper Neno MySQL warehouse
    2. **Lower Neno Refresh**: ETL from Lower Neno OpenMRS to Lower Neno MySQL warehouse
    3. **SQL Server Sync**: Sync both MySQL warehouses to consolidated SQL Server reporting DB
    
    ### Configuration:
    - `maxConcurrentJobs: 1` - Jobs execute serially (same as legacy behavior)
    - Can be triggered manually or scheduled via Airflow UI
    
    ### Key Prefixes:
    - Upper Neno: 10
    - Lower Neno: 20
    """,
) as dag:

    start_pipeline = PythonOperator(
        task_id="start_pipeline",
        python_callable=log_pipeline_start,
        provide_context=True,
    )

    trigger_upper_neno = TriggerDagRunOperator(
        task_id="trigger_upper_neno_refresh",
        trigger_dag_id="apzu_etl_upper_neno",
        wait_for_completion=True,
        poke_interval=60,
        execution_date="{{ execution_date }}",
        reset_dag_run=True,
        conf={"key_prefix": 10},
    )

    trigger_lower_neno = TriggerDagRunOperator(
        task_id="trigger_lower_neno_refresh",
        trigger_dag_id="apzu_etl_lower_neno",
        wait_for_completion=True,
        poke_interval=60,
        execution_date="{{ execution_date }}",
        reset_dag_run=True,
        conf={"key_prefix": 20},
    )

    trigger_sqlserver_sync = TriggerDagRunOperator(
        task_id="trigger_sqlserver_sync",
        trigger_dag_id="apzu_etl_sqlserver_sync",
        wait_for_completion=True,
        poke_interval=60,
        execution_date="{{ execution_date }}",
        reset_dag_run=True,
    )

    complete_pipeline = PythonOperator(
        task_id="complete_pipeline",
        python_callable=log_pipeline_complete,
        provide_context=True,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    (
        start_pipeline
        >> trigger_upper_neno
        >> trigger_lower_neno
        >> trigger_sqlserver_sync
        >> complete_pipeline
    )
