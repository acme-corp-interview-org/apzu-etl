"""
APZU ETL Complex Transformations Job

This Spark job handles complex transformations that are better suited for
Spark than dbt, particularly those involving:
- Complex window functions
- Large-scale data processing
- Cross-database operations

Replaces complex stored procedures like:
- create_last_art_outcome_at_facility
- create_survival_analysis
- create_pepfar_cohort_disaggregated

Author: Devin AI
Date: 2024
"""

import argparse
import logging
from datetime import datetime
from typing import Dict, List, Optional
from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql.functions import (
    col, lit, when, row_number, max as spark_max, min as spark_min,
    datediff, floor, count, sum as spark_sum, coalesce, date_sub,
    current_date, expr
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType, DecimalType
)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def create_spark_session() -> SparkSession:
    """Create and configure Spark session."""
    return (
        SparkSession.builder
        .appName('APZU Complex Transformations')
        .config('spark.sql.adaptive.enabled', 'true')
        .config('spark.sql.adaptive.coalescePartitions.enabled', 'true')
        .getOrCreate()
    )


def create_age_groups(spark: SparkSession) -> DataFrame:
    """
    Create age groups DataFrame for cohort analysis.
    Replaces: create_age_groups stored procedure
    """
    age_groups_data = [
        ('<1', 0, 0, 1),
        ('1-4', 1, 4, 2),
        ('5-9', 5, 9, 3),
        ('10-14', 10, 14, 4),
        ('15-19', 15, 19, 5),
        ('20-24', 20, 24, 6),
        ('25-29', 25, 29, 7),
        ('30-34', 30, 34, 8),
        ('35-39', 35, 39, 9),
        ('40-44', 40, 44, 10),
        ('45-49', 45, 49, 11),
        ('50-54', 50, 54, 12),
        ('55-59', 55, 59, 13),
        ('60-64', 60, 64, 14),
        ('65-69', 65, 69, 15),
        ('70-74', 70, 74, 16),
        ('75-79', 75, 79, 17),
        ('80-84', 80, 84, 18),
        ('85+', 85, 999, 19),
    ]
    
    schema = StructType([
        StructField('age_group', StringType(), False),
        StructField('min_age', IntegerType(), False),
        StructField('max_age', IntegerType(), False),
        StructField('sort_order', IntegerType(), False),
    ])
    
    return spark.createDataFrame(age_groups_data, schema)


def get_age_group_expression():
    """Return SQL expression for age group classification."""
    return when(col('age') < 1, '<1') \
        .when((col('age') >= 1) & (col('age') <= 4), '1-4') \
        .when((col('age') >= 5) & (col('age') <= 9), '5-9') \
        .when((col('age') >= 10) & (col('age') <= 14), '10-14') \
        .when((col('age') >= 15) & (col('age') <= 19), '15-19') \
        .when((col('age') >= 20) & (col('age') <= 24), '20-24') \
        .when((col('age') >= 25) & (col('age') <= 29), '25-29') \
        .when((col('age') >= 30) & (col('age') <= 34), '30-34') \
        .when((col('age') >= 35) & (col('age') <= 39), '35-39') \
        .when((col('age') >= 40) & (col('age') <= 44), '40-44') \
        .when((col('age') >= 45) & (col('age') <= 49), '45-49') \
        .when((col('age') >= 50) & (col('age') <= 54), '50-54') \
        .when((col('age') >= 55) & (col('age') <= 59), '55-59') \
        .when((col('age') >= 60) & (col('age') <= 64), '60-64') \
        .when((col('age') >= 65) & (col('age') <= 69), '65-69') \
        .when((col('age') >= 70) & (col('age') <= 74), '70-74') \
        .when((col('age') >= 75) & (col('age') <= 79), '75-79') \
        .when((col('age') >= 80) & (col('age') <= 84), '80-84') \
        .when(col('age') >= 85, '85+') \
        .otherwise('Unknown')


def create_last_art_outcome_at_facility(
    spark: SparkSession,
    program_states_df: DataFrame,
    program_enrollments_df: DataFrame,
    end_date: str,
    location: Optional[str] = None
) -> DataFrame:
    """
    Create last ART outcome at facility.
    Replaces: create_last_art_outcome_at_facility stored procedure
    
    This procedure uses window functions to find the most recent program state
    for each patient at each facility.
    """
    logger.info(f"Creating last ART outcome at facility for end_date={end_date}, location={location}")
    
    # Join program states with enrollments
    joined_df = program_states_df.alias('ps').join(
        program_enrollments_df.alias('pe'),
        col('ps.patient_program_id') == col('pe.patient_program_id'),
        'inner'
    ).filter(
        (col('pe.program') == 'HIV Program') &
        (col('ps.start_date') <= end_date)
    )
    
    # Apply location filter if specified
    if location:
        joined_df = joined_df.filter(col('pe.location') == location)
    
    # Select relevant columns
    states_df = joined_df.select(
        col('ps.patient_id'),
        col('ps.state'),
        col('ps.start_date'),
        col('ps.end_date'),
        col('pe.location')
    )
    
    # Window function to rank states by date (most recent first)
    window_spec = Window.partitionBy('patient_id', 'location').orderBy(
        col('start_date').desc(),
        col('end_date').desc_nulls_first()
    )
    
    # Get the most recent state for each patient at each location
    ranked_df = states_df.withColumn('rn', row_number().over(window_spec))
    
    result_df = ranked_df.filter(col('rn') == 1).select(
        col('patient_id').alias('pat'),
        col('state'),
        col('start_date'),
        col('location')
    )
    
    logger.info(f"Created last facility outcome for {result_df.count()} patients")
    return result_df


def create_hiv_cohort(
    spark: SparkSession,
    patients_df: DataFrame,
    art_followup_df: DataFrame,
    art_initial_df: DataFrame,
    patient_identifiers_df: DataFrame,
    last_facility_outcome_df: DataFrame,
    start_date: str,
    end_date: str,
    birth_date_divider: int = 365
) -> DataFrame:
    """
    Create HIV cohort for analysis.
    Replaces: create_hiv_cohort stored procedure
    
    This is a complex procedure that joins multiple tables and calculates
    various IPT-related metrics.
    """
    logger.info(f"Creating HIV cohort for period {start_date} to {end_date}")
    
    # Get latest followup visit for each patient
    followup_window = Window.partitionBy('patient_id').orderBy(col('visit_date').desc())
    
    patient_visit_df = art_followup_df.filter(
        col('visit_date') <= end_date
    ).withColumn(
        'rn', row_number().over(followup_window)
    ).filter(col('rn') == 1).select(
        col('patient_id'),
        col('visit_date').alias('followup_visit_date'),
        col('next_appointment_date').alias('last_appt_date'),
        col('art_regimen').alias('current_regimen'),
        col('pregnant_or_lactating'),
        col('systolic_bp'),
        col('diastolic_bp')
    )
    
    # Get initial visit for each patient
    initial_window = Window.partitionBy('patient_id').orderBy(col('visit_date').desc())
    
    patient_initial_df = art_initial_df.filter(
        col('visit_date') <= end_date
    ).withColumn(
        'rn', row_number().over(initial_window)
    ).filter(col('rn') == 1).select(
        col('patient_id'),
        col('visit_date').alias('initial_visit_date'),
        col('pregnant_or_lactating').alias('initial_pregnant_or_lactating'),
        col('transfer_in_date')
    )
    
    # Get IPT visits (last, first, and previous)
    ipt_filter = (
        (col('inh_300').isNotNull()) | (col('inh_300_pills').isNotNull()) |
        (col('rfp_150').isNotNull()) | (col('rfp_150_pills').isNotNull()) |
        (col('rfp_inh').isNotNull()) | (col('rfp_inh_pills').isNotNull())
    )
    
    # Last IPT visit in period
    last_ipt_window = Window.partitionBy('patient_id').orderBy(col('visit_date').desc())
    last_ipt_df = art_followup_df.filter(
        (col('visit_date').between(start_date, end_date)) & ipt_filter
    ).withColumn(
        'rn', row_number().over(last_ipt_window)
    ).filter(col('rn') == 1).select(
        col('patient_id'),
        col('visit_date').alias('last_ipt_date'),
        col('inh_300').alias('last_inh_300'),
        col('inh_300_pills').alias('last_inh_300_pills'),
        col('rfp_150').alias('last_rfp_150'),
        col('rfp_150_pills').alias('last_rfp_150_pills'),
        col('rfp_inh').alias('last_rfp_inh'),
        col('rfp_inh_pills').alias('last_rfp_inh_pills')
    )
    
    # First IPT visit in period
    first_ipt_window = Window.partitionBy('patient_id').orderBy(col('visit_date').asc())
    first_ipt_df = art_followup_df.filter(
        (col('visit_date').between(start_date, end_date)) & ipt_filter
    ).withColumn(
        'rn', row_number().over(first_ipt_window)
    ).filter(col('rn') == 1).select(
        col('patient_id'),
        col('visit_date').alias('first_ipt_date'),
        col('inh_300').alias('first_inh_300'),
        col('inh_300_pills').alias('first_inh_300_pills'),
        col('rfp_150').alias('first_rfp_150'),
        col('rfp_150_pills').alias('first_rfp_150_pills'),
        col('rfp_inh').alias('first_rfp_inh'),
        col('rfp_inh_pills').alias('first_rfp_inh_pills')
    )
    
    # Previous IPT visit (before start date)
    previous_ipt_df = art_followup_df.filter(
        (col('visit_date') < start_date) & ipt_filter
    ).withColumn(
        'rn', row_number().over(last_ipt_window)
    ).filter(col('rn') == 1).select(
        col('patient_id'),
        col('visit_date').alias('previous_ipt_date'),
        col('inh_300').alias('previous_inh_300'),
        col('inh_300_pills').alias('previous_inh_300_pills'),
        col('rfp_150').alias('previous_rfp_150'),
        col('rfp_150_pills').alias('previous_rfp_150_pills'),
        col('rfp_inh').alias('previous_rfp_inh'),
        col('rfp_inh_pills').alias('previous_rfp_inh_pills')
    )
    
    # Get ARV identifiers
    arv_identifiers_df = patient_identifiers_df.filter(
        col('type') == 'ARV Number'
    ).select(
        col('patient_id'),
        col('identifier'),
        col('location')
    )
    
    # Build the cohort
    cohort_df = patients_df.alias('mwp').join(
        patient_visit_df.alias('pv'),
        col('mwp.patient_id') == col('pv.patient_id'),
        'left'
    ).join(
        last_ipt_df.alias('liv'),
        col('mwp.patient_id') == col('liv.patient_id'),
        'left'
    ).join(
        first_ipt_df.alias('fiv'),
        col('mwp.patient_id') == col('fiv.patient_id'),
        'left'
    ).join(
        previous_ipt_df.alias('prv'),
        col('mwp.patient_id') == col('prv.patient_id'),
        'left'
    ).join(
        patient_initial_df.alias('piv'),
        col('mwp.patient_id') == col('piv.patient_id'),
        'left'
    ).join(
        arv_identifiers_df.alias('opi'),
        col('mwp.patient_id') == col('opi.patient_id'),
        'inner'
    ).join(
        last_facility_outcome_df.alias('ops'),
        (col('opi.patient_id') == col('ops.pat')) & 
        (col('opi.location') == col('ops.location')),
        'inner'
    )
    
    # Calculate age based on state
    result_df = cohort_df.withColumn(
        'age',
        when(
            col('ops.state') == 'On antiretrovirals',
            floor(datediff(lit(end_date), col('mwp.birthdate')) / birth_date_divider)
        ).otherwise(
            floor(datediff(col('ops.start_date'), col('mwp.birthdate')) / birth_date_divider)
        )
    ).select(
        col('mwp.patient_id'),
        col('opi.identifier'),
        col('ops.state'),
        col('ops.start_date'),
        col('mwp.gender'),
        col('age'),
        col('ops.location'),
        col('pv.last_appt_date'),
        col('pv.current_regimen'),
        col('pv.pregnant_or_lactating'),
        col('piv.initial_pregnant_or_lactating'),
        col('piv.initial_visit_date'),
        col('piv.transfer_in_date'),
        col('fiv.first_ipt_date'),
        col('fiv.first_inh_300'),
        col('fiv.first_inh_300_pills'),
        col('fiv.first_rfp_150'),
        col('fiv.first_rfp_150_pills'),
        col('fiv.first_rfp_inh'),
        col('fiv.first_rfp_inh_pills'),
        col('liv.last_inh_300'),
        col('liv.last_inh_300_pills'),
        col('liv.last_rfp_150'),
        col('liv.last_rfp_150_pills'),
        col('liv.last_rfp_inh'),
        col('liv.last_rfp_inh_pills'),
        col('liv.last_ipt_date'),
        col('prv.previous_inh_300'),
        col('prv.previous_inh_300_pills'),
        col('prv.previous_rfp_150'),
        col('prv.previous_rfp_150_pills'),
        col('prv.previous_rfp_inh'),
        col('prv.previous_rfp_inh_pills'),
        col('prv.previous_ipt_date'),
        col('pv.systolic_bp'),
        col('pv.diastolic_bp'),
        col('pv.followup_visit_date')
    )
    
    logger.info(f"Created HIV cohort with {result_df.count()} patients")
    return result_df


def create_pepfar_cohort_disaggregated(
    spark: SparkSession,
    hiv_cohort_df: DataFrame,
    end_date: str
) -> DataFrame:
    """
    Create PEPFAR cohort disaggregated by age group, gender, and regimen.
    Replaces: create_pepfar_cohort_disaggregated stored procedure
    """
    logger.info("Creating PEPFAR cohort disaggregated")
    
    # Filter to patients currently on ART
    on_art_df = hiv_cohort_df.filter(col('state') == 'On antiretrovirals')
    
    # Add age group
    with_age_group_df = on_art_df.withColumn('age_group', get_age_group_expression())
    
    # Aggregate by age group, gender, and regimen
    result_df = with_age_group_df.groupBy(
        'age_group',
        'gender',
        'current_regimen'
    ).agg(
        count('*').alias('tx_curr')
    ).orderBy('age_group', 'gender', 'current_regimen')
    
    logger.info(f"Created PEPFAR cohort with {result_df.count()} rows")
    return result_df


def main():
    """Main entry point for complex transformations job."""
    parser = argparse.ArgumentParser(description='APZU Complex Transformations Job')
    parser.add_argument('--jdbc-url', required=True, help='MySQL JDBC URL')
    parser.add_argument('--start-date', required=True, help='Start date (YYYY-MM-DD)')
    parser.add_argument('--end-date', required=True, help='End date (YYYY-MM-DD)')
    parser.add_argument('--location', help='Location filter (optional)')
    parser.add_argument('--output-path', required=True, help='Output path for results')
    
    args = parser.parse_args()
    
    # Create Spark session
    spark = create_spark_session()
    
    # Connection properties
    jdbc_props = {
        'driver': 'com.mysql.cj.jdbc.Driver',
        'fetchsize': '10000',
    }
    
    logger.info("Loading source tables...")
    
    # Load source tables
    patients_df = spark.read.jdbc(args.jdbc_url, 'mw_patient', properties=jdbc_props)
    art_followup_df = spark.read.jdbc(args.jdbc_url, 'mw_art_followup', properties=jdbc_props)
    art_initial_df = spark.read.jdbc(args.jdbc_url, 'mw_art_initial', properties=jdbc_props)
    patient_identifiers_df = spark.read.jdbc(args.jdbc_url, 'omrs_patient_identifier', properties=jdbc_props)
    program_states_df = spark.read.jdbc(args.jdbc_url, 'omrs_program_state', properties=jdbc_props)
    program_enrollments_df = spark.read.jdbc(args.jdbc_url, 'omrs_program_enrollment', properties=jdbc_props)
    
    logger.info("Creating last facility outcome...")
    
    # Create last facility outcome
    last_facility_outcome_df = create_last_art_outcome_at_facility(
        spark=spark,
        program_states_df=program_states_df,
        program_enrollments_df=program_enrollments_df,
        end_date=args.end_date,
        location=args.location
    )
    
    logger.info("Creating HIV cohort...")
    
    # Create HIV cohort
    hiv_cohort_df = create_hiv_cohort(
        spark=spark,
        patients_df=patients_df,
        art_followup_df=art_followup_df,
        art_initial_df=art_initial_df,
        patient_identifiers_df=patient_identifiers_df,
        last_facility_outcome_df=last_facility_outcome_df,
        start_date=args.start_date,
        end_date=args.end_date
    )
    
    logger.info("Creating PEPFAR cohort disaggregated...")
    
    # Create PEPFAR cohort disaggregated
    pepfar_cohort_df = create_pepfar_cohort_disaggregated(
        spark=spark,
        hiv_cohort_df=hiv_cohort_df,
        end_date=args.end_date
    )
    
    # Write results
    logger.info(f"Writing results to {args.output_path}")
    
    hiv_cohort_df.write.mode('overwrite').parquet(f"{args.output_path}/hiv_cohort")
    pepfar_cohort_df.write.mode('overwrite').parquet(f"{args.output_path}/pepfar_cohort_disaggregated")
    
    logger.info("Complex transformations complete")
    
    # Stop Spark session
    spark.stop()


if __name__ == '__main__':
    main()
