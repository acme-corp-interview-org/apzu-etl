"""
APZU ETL SQL Server Sync DAG

This DAG handles the synchronization of data from MySQL warehouses
to the consolidated SQL Server reporting database,
replacing the legacy Pentaho/PETL refresh-sqlserver.yml job.

The pipeline:
1. Iterates over all warehouse tables
2. For each table: drops and recreates in SQL Server
3. Bulk imports data from both Upper and Lower Neno MySQL warehouses
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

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

default_args = {
    "owner": "apzu-etl",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=3),
}

with DAG(
    dag_id="apzu_etl_sqlserver_sync",
    default_args=default_args,
    description="Sync MySQL warehouses to SQL Server - replaces refresh-sqlserver.yml",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["apzu", "etl", "sqlserver", "sync"],
    doc_md=__doc__,
    max_active_tasks=2,
) as dag:

    start = EmptyOperator(task_id="start")

    sync_tasks = []

    for table_name in TABLES_TO_SYNC:
        with TaskGroup(group_id=f"sync_{table_name}") as table_sync:
            create_table = SparkSubmitOperator(
                task_id=f"create_table_{table_name}",
                application="{{ var.value.spark_jobs_dir }}/sqlserver_create_table.py",
                conn_id="spark_default",
                application_args=[
                    "--source-conn", "upper_neno_reporting",
                    "--target-conn", "consolidated_reporting",
                    "--table", table_name,
                ],
                conf={
                    "spark.executor.memory": "1g",
                    "spark.driver.memory": "512m",
                },
            )

            load_upper_neno = SparkSubmitOperator(
                task_id=f"load_upper_neno_{table_name}",
                application="{{ var.value.spark_jobs_dir }}/sqlserver_bulk_import.py",
                conn_id="spark_default",
                application_args=[
                    "--source-conn", "upper_neno_reporting",
                    "--target-conn", "consolidated_reporting",
                    "--table", table_name,
                ],
                conf={
                    "spark.executor.memory": "2g",
                    "spark.driver.memory": "1g",
                },
            )

            load_lower_neno = SparkSubmitOperator(
                task_id=f"load_lower_neno_{table_name}",
                application="{{ var.value.spark_jobs_dir }}/sqlserver_bulk_import.py",
                conn_id="spark_default",
                application_args=[
                    "--source-conn", "lower_neno_reporting",
                    "--target-conn", "consolidated_reporting",
                    "--table", table_name,
                ],
                conf={
                    "spark.executor.memory": "2g",
                    "spark.driver.memory": "1g",
                },
            )

            create_table >> [load_upper_neno, load_lower_neno]

        sync_tasks.append(table_sync)

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    start >> sync_tasks >> end
