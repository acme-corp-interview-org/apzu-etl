"""
APZU ETL SQL Server Sync Job

This Spark job synchronizes data from MySQL warehouse databases (Upper Neno and Lower Neno)
to the consolidated SQL Server reporting database.

Replaces: jobs/refresh-sqlserver.yml (sqlserver-bulk-import job type)

Usage:
    spark-submit sqlserver_sync.py \
        --upper-neno-url jdbc:mysql://host:port/db \
        --lower-neno-url jdbc:mysql://host:port/db \
        --sqlserver-url jdbc:sqlserver://host:port;databaseName=db

Author: Devin AI
Date: 2024
"""

import argparse
import logging
from typing import List, Dict, Any
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import lit

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Tables to sync to SQL Server
# This list corresponds to the iterations in jobs/refresh-sqlserver.yml
TABLES_TO_SYNC: List[str] = [
    # ART Program Tables
    'mw_art_followup',
    'mw_art_initial',
    'mw_art_followup_testing',
    'mw_art_regimen',
    'mw_art_regimen_changes',
    'mw_art_register',
    'mw_art_viral_load',
    'mw_art_visits',
    
    # NCD Program Tables
    'mw_asthma_followup',
    'mw_asthma_initial',
    'mw_chf_followup',
    'mw_chf_initial',
    'mw_ckd_followup',
    'mw_ckd_initial',
    'mw_diabetes_hypertension_followup',
    'mw_diabetes_hypertension_initial',
    'mw_diabetes_hypertension_annual_lab_tests',
    'mw_epilepsy_followup',
    'mw_epilepsy_initial',
    'mw_mental_health_followup',
    'mw_mental_health_initial',
    'mw_ncd_diagnoses',
    'mw_ncd_other_followup',
    'mw_ncd_other_initial',
    'mw_ncd_register',
    'mw_ncd_visits',
    
    # EID Program Tables
    'mw_eid_followup',
    'mw_eid_initial',
    'mw_eid_register',
    'mw_eid_visits',
    'mw_eid_lab_tests',
    
    # Nutrition Program Tables
    'mw_nutrition_adult_initial',
    'mw_nutrition_adult_followup',
    'mw_nutrition_pdc_initial',
    'mw_nutrition_pdc_followup',
    'mw_nutrition_teen_initial',
    'mw_nutrition_teen_followup',
    'mw_nutrition_infant_initial',
    'mw_nutrition_infant_followup',
    
    # PDC Program Tables
    'mw_pdc_initial',
    'mw_pdc_trisomy_21_followup',
    'mw_pdc_developmental_delay_followup',
    'mw_pdc_other_diagnosis_followup',
    'mw_pdc_history_of_hospitalization',
    'mw_pdc_cleft_lip_palate_followup',
    'mw_pdc_diagnoses',
    'mw_pdc_vision_test',
    'mw_pdc_radiology',
    'mw_pdc_complications',
    'mw_pdc_hearing_test',
    'mw_pdc_visits',
    
    # POC Tables
    'mw_poc',
    'mw_poc_checkin',
    'mw_poc_clinical_plan',
    'mw_poc_adherence_counseling',
    'mw_poc_bp',
    'mw_poc_cervical_cancer',
    'mw_poc_eid',
    'mw_poc_htc',
    'mw_poc_nutrition',
    'mw_poc_tb_screening',
    'mw_poc_viral_load_screening',
    
    # TB Program Tables
    'mw_tb_initial',
    'mw_tb_followup',
    'mw_tb_post_lung_disease',
    'mw_tb_test_results',
    
    # Sickle Cell Disease Tables
    'mw_sickle_cell_disease_initial',
    'mw_sickle_cell_disease_quarterly_screening',
    'mw_sickle_cell_disease_annual_screening',
    'mw_sickle_cell_disease_history_of_hospitalization',
    'mw_sickle_cell_disease_followup',
    
    # Core Tables
    'mw_patient',
    'mw_pre_art_register',
    'mw_pre_art_visits',
    'mw_users',
    'mw_lab_tests',
    'mw_lab_tests_recent_period',
    'mw_last_obs_in_period',
    
    # OpenMRS Staging Tables
    'omrs_encounter',
    'omrs_encounter_provider',
    'omrs_obs',
    'omrs_obs_group',
    'omrs_patient',
    'omrs_patient_identifier',
    'omrs_program_enrollment',
    'omrs_program_state',
    'omrs_relationship',
    'omrs_visit',
]


def create_spark_session() -> SparkSession:
    """Create and configure Spark session."""
    return (
        SparkSession.builder
        .appName('APZU SQL Server Sync')
        .config('spark.sql.adaptive.enabled', 'true')
        .config('spark.sql.adaptive.coalescePartitions.enabled', 'true')
        .config('spark.sql.shuffle.partitions', '200')
        .getOrCreate()
    )


def get_mysql_connection_properties() -> Dict[str, str]:
    """Get MySQL JDBC connection properties."""
    return {
        'driver': 'com.mysql.cj.jdbc.Driver',
        'fetchsize': '10000',
        'batchsize': '10000',
    }


def get_sqlserver_connection_properties() -> Dict[str, str]:
    """Get SQL Server JDBC connection properties."""
    return {
        'driver': 'com.microsoft.sqlserver.jdbc.SQLServerDriver',
        'batchsize': '10000',
    }


def read_table_from_mysql(
    spark: SparkSession,
    jdbc_url: str,
    table_name: str,
    properties: Dict[str, str]
) -> DataFrame:
    """Read a table from MySQL database."""
    logger.info(f"Reading table {table_name} from {jdbc_url}")
    
    try:
        df = spark.read.jdbc(
            url=jdbc_url,
            table=table_name,
            properties=properties
        )
        row_count = df.count()
        logger.info(f"Read {row_count} rows from {table_name}")
        return df
    except Exception as e:
        logger.warning(f"Failed to read table {table_name}: {e}")
        return None


def write_table_to_sqlserver(
    df: DataFrame,
    jdbc_url: str,
    table_name: str,
    properties: Dict[str, str],
    mode: str = 'overwrite'
) -> bool:
    """Write a DataFrame to SQL Server."""
    logger.info(f"Writing table {table_name} to SQL Server")
    
    try:
        df.write.jdbc(
            url=jdbc_url,
            table=table_name,
            mode=mode,
            properties=properties
        )
        logger.info(f"Successfully wrote {table_name} to SQL Server")
        return True
    except Exception as e:
        logger.error(f"Failed to write table {table_name}: {e}")
        return False


def sync_table(
    spark: SparkSession,
    table_name: str,
    upper_neno_url: str,
    lower_neno_url: str,
    sqlserver_url: str,
    mysql_props: Dict[str, str],
    sqlserver_props: Dict[str, str]
) -> bool:
    """
    Sync a single table from both MySQL sources to SQL Server.
    
    This replicates the behavior of the sqlserver-bulk-import job type
    in refresh-sqlserver.yml, which:
    1. Drops and recreates the table in SQL Server
    2. Imports data from both Upper Neno and Lower Neno sources
    """
    logger.info(f"Syncing table: {table_name}")
    
    # Read from Upper Neno
    upper_df = read_table_from_mysql(spark, upper_neno_url, table_name, mysql_props)
    
    # Read from Lower Neno
    lower_df = read_table_from_mysql(spark, lower_neno_url, table_name, mysql_props)
    
    # Handle cases where one or both sources don't have the table
    if upper_df is None and lower_df is None:
        logger.warning(f"Table {table_name} not found in either source")
        return False
    
    # Combine data from both sources
    if upper_df is not None and lower_df is not None:
        # Add source column for debugging
        upper_df = upper_df.withColumn('_source', lit('upper_neno'))
        lower_df = lower_df.withColumn('_source', lit('lower_neno'))
        combined_df = upper_df.union(lower_df)
    elif upper_df is not None:
        combined_df = upper_df.withColumn('_source', lit('upper_neno'))
    else:
        combined_df = lower_df.withColumn('_source', lit('lower_neno'))
    
    # Drop the source column before writing (it was just for debugging)
    combined_df = combined_df.drop('_source')
    
    # Write to SQL Server (overwrite mode drops and recreates the table)
    success = write_table_to_sqlserver(
        combined_df,
        sqlserver_url,
        table_name,
        sqlserver_props,
        mode='overwrite'
    )
    
    return success


def main():
    """Main entry point for the SQL Server sync job."""
    parser = argparse.ArgumentParser(description='APZU SQL Server Sync Job')
    parser.add_argument('--upper-neno-url', required=True, help='Upper Neno MySQL JDBC URL')
    parser.add_argument('--lower-neno-url', required=True, help='Lower Neno MySQL JDBC URL')
    parser.add_argument('--sqlserver-url', required=True, help='SQL Server JDBC URL')
    parser.add_argument('--tables', nargs='*', help='Specific tables to sync (default: all)')
    parser.add_argument('--parallel', type=int, default=4, help='Number of parallel table syncs')
    
    args = parser.parse_args()
    
    # Create Spark session
    spark = create_spark_session()
    
    # Get connection properties
    mysql_props = get_mysql_connection_properties()
    sqlserver_props = get_sqlserver_connection_properties()
    
    # Determine which tables to sync
    tables = args.tables if args.tables else TABLES_TO_SYNC
    
    logger.info(f"Starting sync of {len(tables)} tables")
    
    # Track results
    success_count = 0
    failure_count = 0
    failed_tables = []
    
    # Sync each table
    for table_name in tables:
        success = sync_table(
            spark=spark,
            table_name=table_name,
            upper_neno_url=args.upper_neno_url,
            lower_neno_url=args.lower_neno_url,
            sqlserver_url=args.sqlserver_url,
            mysql_props=mysql_props,
            sqlserver_props=sqlserver_props
        )
        
        if success:
            success_count += 1
        else:
            failure_count += 1
            failed_tables.append(table_name)
    
    # Log summary
    logger.info(f"Sync complete: {success_count} succeeded, {failure_count} failed")
    if failed_tables:
        logger.warning(f"Failed tables: {failed_tables}")
    
    # Stop Spark session
    spark.stop()
    
    # Exit with error code if any tables failed
    if failure_count > 0:
        exit(1)


if __name__ == '__main__':
    main()
