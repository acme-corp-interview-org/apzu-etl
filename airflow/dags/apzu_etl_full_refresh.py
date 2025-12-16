"""
APZU ETL Full Refresh DAG

This DAG orchestrates the complete ETL pipeline for the APZU data warehouse,
replacing the legacy Pentaho/PETL refresh-full.yml job.

The pipeline executes:
1. Upper Neno data refresh (OpenMRS -> MySQL warehouse)
2. Lower Neno data refresh (OpenMRS -> MySQL warehouse)
3. SQL Server consolidation (MySQL warehouses -> SQL Server)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.operators.empty import EmptyOperator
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

with DAG(
    dag_id="apzu_etl_full_refresh",
    default_args=default_args,
    description="Full ETL refresh for APZU data warehouse - replaces refresh-full.yml",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["apzu", "etl", "full-refresh"],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="start")

    trigger_upper_neno = TriggerDagRunOperator(
        task_id="trigger_upper_neno_refresh",
        trigger_dag_id="apzu_etl_upper_neno",
        wait_for_completion=True,
        poke_interval=60,
        execution_timeout=timedelta(hours=2),
    )

    trigger_lower_neno = TriggerDagRunOperator(
        task_id="trigger_lower_neno_refresh",
        trigger_dag_id="apzu_etl_lower_neno",
        wait_for_completion=True,
        poke_interval=60,
        execution_timeout=timedelta(hours=2),
    )

    trigger_sqlserver_sync = TriggerDagRunOperator(
        task_id="trigger_sqlserver_sync",
        trigger_dag_id="apzu_etl_sqlserver_sync",
        wait_for_completion=True,
        poke_interval=60,
        execution_timeout=timedelta(hours=2),
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    start >> trigger_upper_neno >> trigger_lower_neno >> trigger_sqlserver_sync >> end
