"""
APZU ETL SQL Server Sync DAG

This DAG replaces the legacy PETL refresh-sqlserver.yml job.
It synchronizes data from MySQL warehouses (Upper and Lower Neno) 
to the consolidated SQL Server reporting database.

Pipeline Steps:
1. For each table: Drop and recreate schema in SQL Server
2. Bulk import data from both MySQL sources
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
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

SPARK_APP_DIR = "/opt/apzu-etl/spark/jobs"

TABLES_TO_SYNC = [
    "mw_art_followup",
    "mw_art_initial",
    "mw_art_followup_testing",
    "mw_art_regimen",
    "mw_art_regimen_changes",
    "mw_art_register",
    "mw_art_viral_load",
    "mw_art_visits",
    "mw_asthma_followup",
    "mw_asthma_initial",
    "mw_chf_followup",
    "mw_chf_initial",
    "mw_ckd_followup",
    "mw_ckd_initial",
    "mw_diabetes_hypertension_followup",
    "mw_diabetes_hypertension_initial",
    "mw_diabetes_hypertension_annual_lab_tests",
    "mw_eid_followup",
    "mw_eid_initial",
    "mw_eid_register",
    "mw_eid_visits",
    "mw_eid_lab_tests",
    "mw_epilepsy_followup",
    "mw_epilepsy_initial",
    "mw_lab_tests",
    "mw_lab_tests_recent_period",
    "mw_last_obs_in_period",
    "mw_mental_health_followup",
    "mw_mental_health_initial",
    "mw_ncd_diagnoses",
    "mw_ncd_other_followup",
    "mw_ncd_other_initial",
    "mw_ncd_register",
    "mw_ncd_visits",
    "mw_nutrition_adult_initial",
    "mw_nutrition_adult_followup",
    "mw_nutrition_pdc_initial",
    "mw_nutrition_pdc_followup",
    "mw_nutrition_teen_initial",
    "mw_nutrition_teen_followup",
    "mw_nutrition_infant_initial",
    "mw_nutrition_infant_followup",
    "mw_patient",
    "mw_pre_art_register",
    "mw_pre_art_visits",
    "mw_pdc_initial",
    "mw_pdc_trisomy_21_followup",
    "mw_pdc_developmental_delay_followup",
    "mw_pdc_other_diagnosis_followup",
    "mw_pdc_history_of_hospitalization",
    "mw_pdc_cleft_lip_palate_followup",
    "mw_pdc_diagnoses",
    "mw_pdc_vision_test",
    "mw_pdc_radiology",
    "mw_pdc_complications",
    "mw_pdc_hearing_test",
    "mw_pdc_visits",
    "mw_poc",
    "mw_poc_checkin",
    "mw_poc_clinical_plan",
    "mw_poc_adherence_counseling",
    "mw_poc_bp",
    "mw_poc_cervical_cancer",
    "mw_poc_eid",
    "mw_poc_htc",
    "mw_poc_nutrition",
    "mw_poc_tb_screening",
    "mw_poc_viral_load_screening",
    "mw_users",
    "mw_sickle_cell_disease_initial",
    "mw_sickle_cell_disease_quarterly_screening",
    "mw_sickle_cell_disease_annual_screening",
    "mw_sickle_cell_disease_history_of_hospitalization",
    "mw_sickle_cell_disease_followup",
    "mw_tb_initial",
    "mw_tb_followup",
    "mw_tb_post_lung_disease",
    "mw_tb_test_results",
    "omrs_encounter",
    "omrs_encounter_provider",
    "omrs_obs",
    "omrs_obs_group",
    "omrs_patient",
    "omrs_patient_identifier",
    "omrs_program_enrollment",
    "omrs_program_state",
    "omrs_relationship",
    "omrs_visit",
]


def log_sync_start(**context):
    """Log the start of SQL Server sync."""
    execution_date = context["execution_date"]
    print(f"Starting SQL Server Sync at {execution_date}")
    print(f"Tables to sync: {len(TABLES_TO_SYNC)}")


def log_sync_complete(**context):
    """Log the completion of SQL Server sync."""
    print(f"SQL Server Sync completed at {datetime.now()}")
    print(f"Synced {len(TABLES_TO_SYNC)} tables")


with DAG(
    dag_id="apzu_etl_sqlserver_sync",
    default_args=default_args,
    description="SQL Server sync - replaces refresh-sqlserver.yml",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["apzu", "etl", "sqlserver", "sync"],
    max_active_runs=1,
    doc_md="""
    ## APZU ETL SQL Server Sync DAG
    
    This DAG synchronizes data from MySQL warehouses to SQL Server.
    It replaces the legacy PETL `refresh-sqlserver.yml` job.
    
    ### Pipeline Steps:
    For each table:
    1. **Create Table**: Drop and recreate table schema in SQL Server
    2. **Bulk Import**: Import data from both Upper and Lower Neno MySQL sources
    
    ### Configuration:
    - Source: upperNenoReporting, lowerNenoReporting (MySQL)
    - Target: consolidatedReporting (SQL Server)
    - maxConcurrentJobs: 1 (tables processed serially)
    - Inner loop: Upper and Lower Neno imports can run in parallel (maxConcurrentJobs: 2)
    
    ### Tables Synced:
    - All mw_* warehouse tables
    - All omrs_* source tables
    """,
) as dag:

    start_sync = PythonOperator(
        task_id="start_sync",
        python_callable=log_sync_start,
        provide_context=True,
    )

    sync_tables = SparkSubmitOperator(
        task_id="sync_tables_to_sqlserver",
        application=f"{SPARK_APP_DIR}/sqlserver_bulk_sync.py",
        name="apzu_sqlserver_sync",
        conn_id="spark_default",
        conf={
            "spark.executor.memory": "4g",
            "spark.driver.memory": "2g",
            "spark.sql.shuffle.partitions": "200",
        },
        application_args=[
            "--tables", ",".join(TABLES_TO_SYNC),
            "--upper-neno-conn", "upper_neno_reporting",
            "--lower-neno-conn", "lower_neno_reporting",
            "--target-conn", "consolidated_reporting",
            "--max-concurrent", "2",
        ],
        verbose=True,
    )

    complete_sync = PythonOperator(
        task_id="complete_sync",
        python_callable=log_sync_complete,
        provide_context=True,
    )

    start_sync >> sync_tables >> complete_sync
