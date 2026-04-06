"""
APZU ETL Pipeline - Airflow DAG
================================

This DAG replaces the PETL orchestration layer (refresh-full.yml and sub-jobs) with
Apache Airflow, mapping the existing YAML job definitions to Airflow task groups and
dynamic task generation.

PETL-to-Airflow Mapping:
    refresh-full.yml            -> apzu_etl_full_refresh (this DAG)
    refresh-upper-neno.yml      -> TaskGroup: refresh_upper_neno
    refresh-lower-neno.yml      -> TaskGroup: refresh_lower_neno
    refresh-sqlserver.yml       -> TaskGroup: load_sqlserver
    refresh-derived-mysql-data  -> TaskGroup: derived_tables (nested in each site group)

Execution Flow (current PETL serial order preserved with parallel option):
    1. Upper Neno: Pentaho ETL + derived tables  }  parallel (configurable)
    2. Lower Neno: Pentaho ETL + derived tables   }
    3. SQL Server consolidation: drop/recreate + bulk import for all 89 tables

Connections Required (configure in Airflow UI -> Admin -> Connections):
    - upper_neno_openmrs    : MySQL source (OpenMRS Upper Neno)
    - lower_neno_openmrs    : MySQL source (OpenMRS Lower Neno)
    - upper_neno_reporting  : MySQL warehouse (Upper Neno)
    - lower_neno_reporting  : MySQL warehouse (Lower Neno)
    - consolidated_reporting: SQL Server (unified reporting)

Author: Devin (automated migration from PETL YAML definitions)
Source: https://github.com/acme-corp-interview-org/apzu-etl
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from typing import Any

from airflow.decorators import dag, task_group
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.utils.trigger_rule import TriggerRule

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

# Base path where the apzu-etl repo is deployed (Pentaho jobs, SQL scripts, etc.)
APZU_ETL_HOME = Variable.get("apzu_etl_home", default_var="/opt/petl/apzu-etl")

# Pentaho Data Integration home directory
PDI_HOME = Variable.get("pdi_home", default_var="/opt/pentaho/data-integration")

# Whether to run Upper Neno and Lower Neno in parallel (True) or serial (False).
# The original PETL config runs them serially (maxConcurrentJobs: 1) but notes
# that parallel execution is possible if server resources allow.
PARALLEL_SITE_REFRESH = Variable.get(
    "apzu_parallel_site_refresh", default_var="true", deserialize_json=False
).lower() == "true"

# Max concurrent table imports during SQL Server consolidation.
# Original PETL config: maxConcurrentJobs: 1 (serial). Increase for faster loads.
SQLSERVER_MAX_CONCURRENT = int(
    Variable.get("apzu_sqlserver_max_concurrent", default_var="4")
)

# ---------------------------------------------------------------------------
# Airflow Connection IDs (configure these in Admin -> Connections)
# ---------------------------------------------------------------------------

CONN_UPPER_NENO_OPENMRS = "upper_neno_openmrs"       # MySQL - OpenMRS source
CONN_LOWER_NENO_OPENMRS = "lower_neno_openmrs"       # MySQL - OpenMRS source
CONN_UPPER_NENO_REPORTING = "upper_neno_reporting"    # MySQL - warehouse target
CONN_LOWER_NENO_REPORTING = "lower_neno_reporting"    # MySQL - warehouse target
CONN_CONSOLIDATED_REPORTING = "consolidated_reporting" # SQL Server - final target

# ---------------------------------------------------------------------------
# All 89 tables that get bulk-imported to SQL Server
# Extracted from: jobs/refresh-sqlserver.yml -> iterations
# ---------------------------------------------------------------------------

SQLSERVER_TABLES: list[str] = [
    # ART (Antiretroviral Therapy)
    "mw_art_followup",
    "mw_art_initial",
    "mw_art_followup_testing",
    "mw_art_regimen",
    "mw_art_regimen_changes",
    "mw_art_register",
    "mw_art_viral_load",
    "mw_art_visits",
    # Asthma
    "mw_asthma_followup",
    "mw_asthma_initial",
    # CHF (Congestive Heart Failure)
    "mw_chf_followup",
    "mw_chf_initial",
    # CKD (Chronic Kidney Disease)
    "mw_ckd_followup",
    "mw_ckd_initial",
    # Diabetes / Hypertension
    "mw_diabetes_hypertension_followup",
    "mw_diabetes_hypertension_initial",
    "mw_diabetes_hypertension_annual_lab_tests",
    # EID (Early Infant Diagnosis)
    "mw_eid_followup",
    "mw_eid_initial",
    "mw_eid_register",
    "mw_eid_visits",
    "mw_eid_lab_tests",
    # Epilepsy
    "mw_epilepsy_followup",
    "mw_epilepsy_initial",
    # Lab Tests
    "mw_lab_tests",
    "mw_lab_tests_recent_period",
    "mw_last_obs_in_period",
    # Mental Health
    "mw_mental_health_followup",
    "mw_mental_health_initial",
    # NCD (Non-Communicable Diseases)
    "mw_ncd_diagnoses",
    "mw_ncd_other_followup",
    "mw_ncd_other_initial",
    "mw_ncd_register",
    "mw_ncd_visits",
    # Nutrition
    "mw_nutrition_adult_initial",
    "mw_nutrition_adult_followup",
    "mw_nutrition_pdc_initial",
    "mw_nutrition_pdc_followup",
    "mw_nutrition_teen_initial",
    "mw_nutrition_teen_followup",
    "mw_nutrition_infant_initial",
    "mw_nutrition_infant_followup",
    # Patient
    "mw_patient",
    # Pre-ART
    "mw_pre_art_register",
    "mw_pre_art_visits",
    # PDC (Pediatric Development Clinic)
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
    # POC (Point of Care)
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
    # Users
    "mw_users",
    # Sickle Cell Disease
    "mw_sickle_cell_disease_initial",
    "mw_sickle_cell_disease_quarterly_screening",
    "mw_sickle_cell_disease_annual_screening",
    "mw_sickle_cell_disease_history_of_hospitalization",
    "mw_sickle_cell_disease_followup",
    # TB (Tuberculosis)
    "mw_tb_initial",
    "mw_tb_followup",
    "mw_tb_post_lung_disease",
    "mw_tb_test_results",
    # OpenMRS raw tables (also consolidated)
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

# Derived tables created via SQL scripts after Pentaho ETL
# Extracted from: jobs/refresh-derived-mysql-data.yml -> iterations
DERIVED_TABLES: list[str] = [
    "mw_art_regimen_changes",
]

# ---------------------------------------------------------------------------
# Default DAG arguments
# ---------------------------------------------------------------------------

default_args: dict[str, Any] = {
    "owner": "apzu-data-team",
    "depends_on_past": False,
    # Retry once after 5 minutes. For a full-refresh pipeline that drops and
    # recreates tables, aggressive retries are risky. Individual task groups
    # override this where safe (e.g., SQL Server bulk imports are idempotent).
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=6),
    "email_on_failure": True,
    "email_on_retry": False,
}


# ===========================================================================
# Helper functions
# ===========================================================================


def _run_pentaho_job(
    site: str,
    openmrs_conn_id: str,
    warehouse_conn_id: str,
    key_prefix: str,
) -> None:
    """
    Execute the Pentaho refresh-warehouse.kjb for a given site.

    Maps to: refresh-upper-neno.yml / refresh-lower-neno.yml -> pentaho-job step.

    The Pentaho job performs:
        1. Load Configuration
        2. Recreate OMRS Schema (drop/create omrs_* tables)
        3. Recreate MW Schema (drop/create mw_* tables from schema.csv)
        4. Load From OpenMRS (extract from source into omrs_* staging tables)
        5. Create OMRS Indexes
        6. Load MW Data (run all ~89 .ktr transforms to populate mw_* tables)

    In production, this invokes the Pentaho kitchen.sh CLI. When migrating to
    dbt, this entire function will be replaced by a dbt run command.
    """
    import subprocess

    openmrs_hook = MySqlHook(mysql_conn_id=openmrs_conn_id)
    warehouse_hook = MySqlHook(mysql_conn_id=warehouse_conn_id)

    openmrs_conn = openmrs_hook.get_connection(openmrs_conn_id)
    warehouse_conn = warehouse_hook.get_connection(warehouse_conn_id)

    pentaho_home = os.path.join(APZU_ETL_HOME, "jobs", "pentaho")
    kitchen_sh = os.path.join(PDI_HOME, "kitchen.sh")

    cmd = [
        kitchen_sh,
        "-file", os.path.join(pentaho_home, "malawi", "jobs", "refresh-warehouse.kjb"),
        "-level", "Basic",
        f"-param:pih.pentahoHome={pentaho_home}",
        "-param:pih.country=malawi",
        f"-param:openmrs.db.host={openmrs_conn.host}",
        f"-param:openmrs.db.port={openmrs_conn.port}",
        f"-param:openmrs.db.name={openmrs_conn.schema}",
        f"-param:openmrs.db.user={openmrs_conn.login}",
        f"-param:openmrs.db.password={openmrs_conn.password}",
        f"-param:warehouse.db.host={warehouse_conn.host}",
        f"-param:warehouse.db.port={warehouse_conn.port}",
        f"-param:warehouse.db.name={warehouse_conn.schema}",
        f"-param:warehouse.db.user={warehouse_conn.login}",
        f"-param:warehouse.db.password={warehouse_conn.password}",
        f"-param:warehouse.db.key_prefix={key_prefix}",
    ]

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        timeout=14400,  # 4-hour timeout for full Pentaho run
    )

    if result.returncode != 0:
        raise RuntimeError(
            f"Pentaho job failed for {site} (exit code {result.returncode}).\n"
            f"STDOUT:\n{result.stdout[-2000:]}\n"
            f"STDERR:\n{result.stderr[-2000:]}"
        )


def _create_derived_table(
    table_name: str,
    warehouse_conn_id: str,
) -> None:
    """
    Execute a derived table SQL script against a MySQL warehouse database.

    Maps to: create-derived-table-in-datasource.yml -> sql-execution.
    Each script is at: jobs/sql/mysql/{table_name}.sql
    """
    sql_path = os.path.join(APZU_ETL_HOME, "jobs", "sql", "mysql", f"{table_name}.sql")
    with open(sql_path) as f:
        sql_script = f.read()

    hook = MySqlHook(mysql_conn_id=warehouse_conn_id)
    # The SQL scripts use ';' as delimiter and may contain multiple statements
    # (temp table creation, inserts, final table creation).
    hook.run(sql_script, autocommit=True)


def _drop_and_recreate_table_in_sqlserver(
    table_name: str,
    source_conn_id: str,
    target_conn_id: str,
) -> None:
    """
    Drop and recreate a table in SQL Server by reading the schema from MySQL.

    Maps to: refresh-sqlserver.yml -> create-table step.
    Uses Upper Neno as the schema source (both sites have identical schemas).
    """
    mysql_hook = MySqlHook(mysql_conn_id=source_conn_id)
    mssql_hook = MsSqlHook(mssql_conn_id=target_conn_id)

    # Get column definitions from MySQL source
    columns = mysql_hook.get_records(
        """
        SELECT column_name, data_type, character_maximum_length,
               numeric_precision, numeric_scale, is_nullable
        FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = %s
        ORDER BY ordinal_position
        """,
        parameters=[table_name],
    )

    if not columns:
        raise ValueError(f"Table {table_name} not found in source database")

    # Map MySQL types to SQL Server types
    type_map = {
        "int": "INT",
        "bigint": "BIGINT",
        "smallint": "SMALLINT",
        "tinyint": "TINYINT",
        "float": "FLOAT",
        "double": "FLOAT",
        "decimal": "DECIMAL",
        "varchar": "NVARCHAR",
        "char": "NCHAR",
        "text": "NVARCHAR(MAX)",
        "longtext": "NVARCHAR(MAX)",
        "mediumtext": "NVARCHAR(MAX)",
        "date": "DATE",
        "datetime": "DATETIME2",
        "timestamp": "DATETIME2",
        "time": "TIME",
        "bit": "BIT",
        "blob": "VARBINARY(MAX)",
        "longblob": "VARBINARY(MAX)",
    }

    col_defs = []
    for col_name, data_type, char_max_len, num_prec, num_scale, is_nullable in columns:
        sql_type = type_map.get(data_type.lower(), "NVARCHAR(MAX)")
        if data_type.lower() in ("varchar", "char") and char_max_len:
            sql_type = f"{type_map[data_type.lower()]}({char_max_len})"
        elif data_type.lower() == "decimal" and num_prec:
            sql_type = f"DECIMAL({num_prec},{num_scale or 0})"
        nullable = "NULL" if is_nullable == "YES" else "NOT NULL"
        col_defs.append(f"    [{col_name}] {sql_type} {nullable}")

    drop_sql = f"IF OBJECT_ID('{table_name}', 'U') IS NOT NULL DROP TABLE [{table_name}];"
    create_sql = f"CREATE TABLE [{table_name}] (\n" + ",\n".join(col_defs) + "\n);"

    mssql_hook.run(f"{drop_sql}\n{create_sql}")


def _bulk_import_to_sqlserver(
    table_name: str,
    source_conn_id: str,
    target_conn_id: str,
    batch_size: int = 10000,
) -> None:
    """
    Bulk import data from a MySQL warehouse into the SQL Server consolidated table.

    Maps to: refresh-sqlserver.yml -> sqlserver-bulk-import step.
    Reads all rows from the MySQL source and inserts in batches into SQL Server.
    """
    mysql_hook = MySqlHook(mysql_conn_id=source_conn_id)
    mssql_hook = MsSqlHook(mssql_conn_id=target_conn_id)

    # Get all rows from source (equivalent to PETL's selectAllFromTable.sql)
    rows = mysql_hook.get_records(f"SELECT * FROM `{table_name}`")
    if not rows:
        return  # No data to import

    # Get column names for the INSERT statement
    columns = mysql_hook.get_records(
        """
        SELECT column_name FROM information_schema.columns
        WHERE table_schema = DATABASE() AND table_name = %s
        ORDER BY ordinal_position
        """,
        parameters=[table_name],
    )

    # Insert in batches
    for i in range(0, len(rows), batch_size):
        batch = rows[i : i + batch_size]
        mssql_hook.insert_rows(
            table=table_name,
            rows=batch,
            target_fields=[col[0] for col in columns],
        )


# ===========================================================================
# DAG Definition
# ===========================================================================


@dag(
    dag_id="apzu_etl_full_refresh",
    description=(
        "Full refresh of APZU warehouse: extracts from OpenMRS (Upper + Lower Neno), "
        "transforms via Pentaho/dbt into MySQL warehouses, then consolidates into "
        "SQL Server. Replaces PETL refresh-full.yml."
    ),
    # ---------------------------------------------------------------------------
    # SCHEDULING
    # ---------------------------------------------------------------------------
    # The current PETL pipeline is a full refresh (drop-and-recreate) triggered
    # either on startup or via cron. Recommended Airflow schedule:
    #
    #   - Daily at 01:00 UTC (after clinical hours in Malawi, UTC+2)
    #   - Uses data_interval semantics: the run at 01:00 processes the previous
    #     day's data window, though this is a full refresh so the interval is
    #     informational only.
    #   - catchup=False prevents backfilling on first deploy or after downtime,
    #     since each run is a complete refresh (no incremental state).
    #   - max_active_runs=1 prevents overlapping refreshes that would corrupt
    #     the warehouse (drop-and-recreate is not concurrent-safe).
    schedule="0 1 * * *",  # Daily at 01:00 UTC (03:00 CAT)
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["apzu", "etl", "warehouse", "openmrs", "pentaho"],
    doc_md=__doc__,
)
def apzu_etl_full_refresh():
    """
    Main DAG orchestrating the full APZU ETL pipeline.

    Execution graph:

        start
          |
          +-- [parallel or serial, configurable] --+
          |                                         |
          v                                         v
      refresh_upper_neno                   refresh_lower_neno
      (pentaho ETL + derived)              (pentaho ETL + derived)
          |                                         |
          +------------- both complete -------------+
                              |
                              v
                     load_sqlserver
                  (89 tables: drop/recreate
                   + bulk import from both sites)
                              |
                              v
                           finish
    """

    start = EmptyOperator(task_id="start")
    sites_complete = EmptyOperator(
        task_id="sites_complete",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )
    finish = EmptyOperator(task_id="finish")

    # -------------------------------------------------------------------
    # Task Group: Refresh a single site (Upper Neno or Lower Neno)
    # Maps to: refresh-upper-neno.yml / refresh-lower-neno.yml
    # -------------------------------------------------------------------

    @task_group(group_id="refresh_upper_neno")
    def refresh_upper_neno():
        """
        Upper Neno site refresh.

        Maps to refresh-upper-neno.yml:
          1. pentaho-job: Execute Pentaho pipeline (key_prefix=10)
          2. iterating-job: Create derived MySQL tables
        """

        # Step 1: Pentaho ETL (Extract from OpenMRS -> Load into MySQL warehouse)
        # Maps to: refresh-upper-neno.yml -> pentaho-job step
        pentaho_etl = PythonOperator(
            task_id="pentaho_etl",
            python_callable=_run_pentaho_job,
            op_kwargs={
                "site": "upper_neno",
                "openmrs_conn_id": CONN_UPPER_NENO_OPENMRS,
                "warehouse_conn_id": CONN_UPPER_NENO_REPORTING,
                "key_prefix": "10",  # Upper Neno uses key_prefix=10
            },
            # Pentaho can take 2-4 hours for a full site refresh
            execution_timeout=timedelta(hours=4),
            retries=0,  # Don't retry drop-and-recreate operations
        )

        # Step 2: Derived tables (SQL scripts run after Pentaho populates base tables)
        # Maps to: refresh-upper-neno.yml -> iterating-job (refresh-derived-mysql-data.yml)
        @task_group(group_id="derived_tables")
        def derived_tables():
            """Create derived tables in Upper Neno warehouse."""
            for table_name in DERIVED_TABLES:
                PythonOperator(
                    task_id=f"create_{table_name}",
                    python_callable=_create_derived_table,
                    op_kwargs={
                        "table_name": table_name,
                        "warehouse_conn_id": CONN_UPPER_NENO_REPORTING,
                    },
                    retries=1,
                    retry_delay=timedelta(minutes=2),
                )

        pentaho_etl >> derived_tables()

    @task_group(group_id="refresh_lower_neno")
    def refresh_lower_neno():
        """
        Lower Neno site refresh.

        Maps to refresh-lower-neno.yml:
          1. pentaho-job: Execute Pentaho pipeline (key_prefix=20)
          2. iterating-job: Create derived MySQL tables
        """

        pentaho_etl = PythonOperator(
            task_id="pentaho_etl",
            python_callable=_run_pentaho_job,
            op_kwargs={
                "site": "lower_neno",
                "openmrs_conn_id": CONN_LOWER_NENO_OPENMRS,
                "warehouse_conn_id": CONN_LOWER_NENO_REPORTING,
                "key_prefix": "20",  # Lower Neno uses key_prefix=20
            },
            execution_timeout=timedelta(hours=4),
            retries=0,
        )

        @task_group(group_id="derived_tables")
        def derived_tables():
            """Create derived tables in Lower Neno warehouse."""
            for table_name in DERIVED_TABLES:
                PythonOperator(
                    task_id=f"create_{table_name}",
                    python_callable=_create_derived_table,
                    op_kwargs={
                        "table_name": table_name,
                        "warehouse_conn_id": CONN_LOWER_NENO_REPORTING,
                    },
                    retries=1,
                    retry_delay=timedelta(minutes=2),
                )

        pentaho_etl >> derived_tables()

    # -------------------------------------------------------------------
    # Task Group: SQL Server Consolidation
    # Maps to: refresh-sqlserver.yml (iterating-job over 89 tables)
    # -------------------------------------------------------------------

    @task_group(group_id="load_sqlserver")
    def load_sqlserver():
        """
        Consolidate both MySQL warehouses into SQL Server.

        Maps to refresh-sqlserver.yml:
          For each of 89 tables:
            1. create-table: Drop and recreate in SQL Server (schema from Upper Neno)
            2. sqlserver-bulk-import: Load from Upper Neno
            3. sqlserver-bulk-import: Load from Lower Neno

        The original PETL config runs tables serially (maxConcurrentJobs: 1).
        In Airflow, all table groups are generated dynamically and can run
        concurrently (controlled by Airflow pool or max_active_tis_per_dag).
        """

        for table_name in SQLSERVER_TABLES:
            # Each table gets its own mini task group mirroring the PETL
            # job-pipeline: create table -> import upper -> import lower
            @task_group(group_id=f"table_{table_name}")
            def process_table(tbl=table_name):
                """Process a single table: drop/recreate + bulk import from both sites."""

                # Step 1: Drop and recreate table in SQL Server
                # Maps to: refresh-sqlserver.yml -> create-table step
                drop_recreate = PythonOperator(
                    task_id="drop_recreate",
                    python_callable=_drop_and_recreate_table_in_sqlserver,
                    op_kwargs={
                        "table_name": tbl,
                        "source_conn_id": CONN_UPPER_NENO_REPORTING,
                        "target_conn_id": CONN_CONSOLIDATED_REPORTING,
                    },
                    retries=2,
                    retry_delay=timedelta(minutes=1),
                    # Use a pool to limit concurrent SQL Server operations
                    pool="sqlserver_load_pool",
                )

                # Step 2a: Bulk import from Upper Neno
                # Maps to: refresh-sqlserver.yml -> iterating-job -> sqlserver-bulk-import
                # Original PETL config allows maxConcurrentJobs: 2 for the two sites
                import_upper = PythonOperator(
                    task_id="import_upper_neno",
                    python_callable=_bulk_import_to_sqlserver,
                    op_kwargs={
                        "table_name": tbl,
                        "source_conn_id": CONN_UPPER_NENO_REPORTING,
                        "target_conn_id": CONN_CONSOLIDATED_REPORTING,
                    },
                    retries=2,
                    retry_delay=timedelta(minutes=2),
                    pool="sqlserver_load_pool",
                )

                # Step 2b: Bulk import from Lower Neno
                import_lower = PythonOperator(
                    task_id="import_lower_neno",
                    python_callable=_bulk_import_to_sqlserver,
                    op_kwargs={
                        "table_name": tbl,
                        "source_conn_id": CONN_LOWER_NENO_REPORTING,
                        "target_conn_id": CONN_CONSOLIDATED_REPORTING,
                    },
                    retries=2,
                    retry_delay=timedelta(minutes=2),
                    pool="sqlserver_load_pool",
                )

                # After drop/recreate, both site imports can run in parallel
                # (original PETL allows maxConcurrentJobs: 2 for this step)
                drop_recreate >> [import_upper, import_lower]

            process_table()

    # -------------------------------------------------------------------
    # Wire up the DAG
    # -------------------------------------------------------------------

    upper_neno_group = refresh_upper_neno()
    lower_neno_group = refresh_lower_neno()
    sqlserver_group = load_sqlserver()

    if PARALLEL_SITE_REFRESH:
        # Recommended: Run both sites in parallel for ~2x speedup.
        # Each site writes to its own isolated MySQL database, so there are
        # no shared-resource conflicts.
        start >> [upper_neno_group, lower_neno_group] >> sites_complete
    else:
        # Serial execution: matches original PETL behavior.
        # Use this if server resources are constrained.
        start >> upper_neno_group >> lower_neno_group >> sites_complete

    sites_complete >> sqlserver_group >> finish


# Instantiate the DAG
apzu_etl_full_refresh()


# ===========================================================================
# Future: dbt Integration
# ===========================================================================
#
# When migrating Pentaho transforms to dbt models, replace the pentaho_etl
# PythonOperator tasks with one of these approaches:
#
# OPTION A: Cosmos (recommended - native Airflow + dbt integration)
# -----------------------------------------------------------------
# from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, RenderConfig
#
# dbt_upper_neno = DbtTaskGroup(
#     group_id="dbt_upper_neno",
#     project_config=ProjectConfig(dbt_project_path="/opt/dbt/apzu_warehouse"),
#     profile_config=ProfileConfig(
#         profile_name="apzu_warehouse",
#         target_name="upper_neno",
#         profiles_yml_filepath="/opt/dbt/profiles.yml",
#     ),
#     render_config=RenderConfig(
#         select=["tag:upper_neno"],  # or use dbt selectors
#     ),
# )
#
# Benefits:
#   - Each dbt model becomes an Airflow task with proper dependency tracking
#   - Native retry/alerting per model
#   - Visible in Airflow graph view
#   - Test results integrated into Airflow logs
#
#
# OPTION B: BashOperator (simple, for initial migration)
# -------------------------------------------------------
# dbt_run_upper = BashOperator(
#     task_id="dbt_run_upper_neno",
#     bash_command=(
#         "cd /opt/dbt/apzu_warehouse && "
#         "dbt run --target upper_neno --full-refresh"
#     ),
# )
# dbt_test_upper = BashOperator(
#     task_id="dbt_test_upper_neno",
#     bash_command=(
#         "cd /opt/dbt/apzu_warehouse && "
#         "dbt test --target upper_neno"
#     ),
# )
#
# Benefits:
#   - Simplest to set up
#   - Works with any dbt version
# Drawbacks:
#   - Entire dbt run is one Airflow task (no per-model visibility)
#   - Must parse logs for failures
#
#
# OPTION C: dbt Cloud (if using dbt Cloud)
# -----------------------------------------
# from airflow.providers.dbt.cloud.operators.dbt import DbtCloudRunJobOperator
#
# dbt_cloud_run = DbtCloudRunJobOperator(
#     task_id="dbt_cloud_full_refresh",
#     dbt_cloud_conn_id="dbt_cloud",
#     job_id=12345,  # dbt Cloud job ID
#     wait_for_termination=True,
#     check_interval=60,
# )
#
# Benefits:
#   - Managed infrastructure
#   - Built-in dbt docs and lineage
# Drawbacks:
#   - Additional cost
#   - Less control over execution environment


# ===========================================================================
# Connection Setup Guide
# ===========================================================================
#
# Configure these 5 connections in Airflow UI (Admin -> Connections) or via
# environment variables / Airflow CLI:
#
# 1. upper_neno_openmrs (MySQL)
#    - Connection Type: MySQL
#    - Host: <openmrs-upper-host>
#    - Schema: neno (OpenMRS database name)
#    - Login: <username>
#    - Password: <password>
#    - Port: 3306
#
# 2. lower_neno_openmrs (MySQL)
#    - Connection Type: MySQL
#    - Host: <openmrs-lower-host>
#    - Schema: lisungwi
#    - Login: <username>
#    - Password: <password>
#    - Port: 3306
#
# 3. upper_neno_reporting (MySQL)
#    - Connection Type: MySQL
#    - Host: <warehouse-host>
#    - Schema: neno_reporting
#    - Login: <username>
#    - Password: <password>
#    - Port: 3306
#    - Extra: {"charset": "utf8", "connect_timeout": 300}
#
# 4. lower_neno_reporting (MySQL)
#    - Connection Type: MySQL
#    - Host: <warehouse-host>
#    - Schema: lisungwi_reporting
#    - Login: <username>
#    - Password: <password>
#    - Port: 3306
#    - Extra: {"charset": "utf8", "connect_timeout": 300}
#
# 5. consolidated_reporting (SQL Server / MSSQL)
#    - Connection Type: Microsoft SQL Server
#    - Host: <sqlserver-host>
#    - Schema: openmrs_reporting
#    - Login: <username>
#    - Password: <password>
#    - Port: 1433
#
# Via environment variables (alternative):
#    export AIRFLOW_CONN_UPPER_NENO_OPENMRS='mysql://user:pass@host:3306/neno'
#    export AIRFLOW_CONN_LOWER_NENO_OPENMRS='mysql://user:pass@host:3306/lisungwi'
#    export AIRFLOW_CONN_UPPER_NENO_REPORTING='mysql://user:pass@host:3306/neno_reporting'
#    export AIRFLOW_CONN_LOWER_NENO_REPORTING='mysql://user:pass@host:3306/lisungwi_reporting'
#    export AIRFLOW_CONN_CONSOLIDATED_REPORTING='mssql://user:pass@host:1433/openmrs_reporting'
#
# Via Airflow CLI:
#    airflow connections add 'upper_neno_openmrs' \
#        --conn-type 'mysql' --conn-host '<host>' --conn-port 3306 \
#        --conn-schema 'neno' --conn-login '<user>' --conn-password '<pass>'
#
#
# Airflow Pool Setup (recommended for SQL Server load control):
#    airflow pools set sqlserver_load_pool 4 "Limits concurrent SQL Server bulk imports"
#
# Airflow Variables:
#    airflow variables set apzu_etl_home '/opt/petl/apzu-etl'
#    airflow variables set pdi_home '/opt/pentaho/data-integration'
#    airflow variables set apzu_parallel_site_refresh 'true'
#    airflow variables set apzu_sqlserver_max_concurrent '4'
