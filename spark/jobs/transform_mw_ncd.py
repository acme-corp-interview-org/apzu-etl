"""
Spark job to transform NCD (Non-Communicable Disease) data from OpenMRS staging tables.

This job replaces the Pentaho transformations for NCD data:
- import-into-mw-ncd-register.ktr
- import-into-mw-ncd-visits.ktr
- import-into-mw-ncd-diagnoses.ktr
- import-into-mw-diabetes-hypertension-followup.ktr
- import-into-mw-diabetes-hypertension-initial.ktr

Usage:
    spark-submit transform_mw_ncd.py \
        --conn upper_neno_reporting \
        --key-prefix 10
"""

import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, max as spark_max, min as spark_min,
    to_date, monotonically_increasing_id, coalesce, array_contains
)


def get_connection_config(conn_name: str) -> dict:
    """Get database connection configuration from environment variables."""
    prefix = conn_name.upper().replace("_", "_")
    return {
        "host": os.environ.get(f"{prefix}_HOST", "localhost"),
        "port": os.environ.get(f"{prefix}_PORT", "3306"),
        "database": os.environ.get(f"{prefix}_DATABASE", ""),
        "user": os.environ.get(f"{prefix}_USER", "root"),
        "password": os.environ.get(f"{prefix}_PASSWORD", ""),
    }


def get_jdbc_url(config: dict) -> str:
    """Build JDBC URL from connection configuration."""
    return f"jdbc:mysql://{config['host']}:{config['port']}/{config['database']}"


def read_table(spark: SparkSession, config: dict, table_name: str):
    """Read a table from the database."""
    url = get_jdbc_url(config)
    return spark.read.format("jdbc").options(
        url=url,
        dbtable=table_name,
        user=config["user"],
        password=config["password"],
        driver="com.mysql.cj.jdbc.Driver",
    ).load()


def write_table(df, config: dict, table_name: str, mode: str = "overwrite"):
    """Write a DataFrame to the database."""
    url = get_jdbc_url(config)
    df.write.format("jdbc").options(
        url=url,
        dbtable=table_name,
        user=config["user"],
        password=config["password"],
        driver="com.mysql.cj.jdbc.Driver",
    ).mode(mode).save()


def transform_ncd_register(spark: SparkSession, config: dict) -> None:
    """Transform NCD register data."""
    
    omrs_program_enrollment = read_table(spark, config, "omrs_program_enrollment")
    omrs_patient_identifier = read_table(spark, config, "omrs_patient_identifier")
    
    ncd_enrollments = omrs_program_enrollment.filter(
        col("program") == "Chronic Care Program"
    )
    
    ncd_identifiers = omrs_patient_identifier.filter(
        col("type") == "Chronic Care Number"
    ).select(
        col("patient_id"),
        col("identifier").alias("ncd_number"),
        col("location")
    )
    
    mw_ncd_register = ncd_enrollments.join(
        ncd_identifiers,
        ["patient_id"],
        "left"
    ).select(
        col("patient_id"),
        col("ncd_number"),
        col("date_enrolled").alias("enrollment_date"),
        col("date_completed").alias("completion_date"),
        col("location")
    )
    
    write_table(mw_ncd_register, config, "mw_ncd_register")
    print(f"Successfully transformed {mw_ncd_register.count()} NCD register entries")


def transform_ncd_visits(spark: SparkSession, config: dict) -> None:
    """Transform NCD visits data."""
    
    omrs_encounter = read_table(spark, config, "omrs_encounter")
    
    ncd_encounter_types = [
        "DIABETES HYPERTENSION FOLLOWUP",
        "DIABETES HYPERTENSION INITIAL",
        "ASTHMA_FOLLOWUP", "ASTHMA FOLLOWUP",
        "ASTHMA_INITIAL", "ASTHMA INITIAL",
        "EPILEPSY_FOLLOWUP", "EPILEPSY FOLLOWUP",
        "EPILEPSY_INITIAL", "EPILEPSY INITIAL",
        "MENTAL_HEALTH_FOLLOWUP", "MENTAL HEALTH FOLLOWUP",
        "MENTAL_HEALTH_INITIAL", "MENTAL HEALTH INITIAL",
        "CHF_FOLLOWUP", "CHF FOLLOWUP",
        "CHF_INITIAL", "CHF INITIAL",
        "CKD_FOLLOWUP", "CKD FOLLOWUP",
        "CKD_INITIAL", "CKD INITIAL",
    ]
    
    ncd_encounters = omrs_encounter.filter(
        col("encounter_type").isin(ncd_encounter_types)
    )
    
    mw_ncd_visits = ncd_encounters.select(
        col("patient_id"),
        to_date(col("encounter_datetime")).alias("visit_date"),
        col("location"),
        col("encounter_type"),
        when(col("encounter_type").contains("DIABETES") | col("encounter_type").contains("HYPERTENSION"), lit(True)).otherwise(lit(False)).alias("diabetes_hypertension_visit"),
        when(col("encounter_type").contains("ASTHMA"), lit(True)).otherwise(lit(False)).alias("asthma_visit"),
        when(col("encounter_type").contains("EPILEPSY"), lit(True)).otherwise(lit(False)).alias("epilepsy_visit"),
        when(col("encounter_type").contains("MENTAL"), lit(True)).otherwise(lit(False)).alias("mental_health_visit"),
        when(col("encounter_type").contains("CHF"), lit(True)).otherwise(lit(False)).alias("chf_visit"),
        when(col("encounter_type").contains("CKD"), lit(True)).otherwise(lit(False)).alias("ckd_visit"),
    ).distinct()
    
    write_table(mw_ncd_visits, config, "mw_ncd_visits")
    print(f"Successfully transformed {mw_ncd_visits.count()} NCD visits")


def transform_ncd_diagnoses(spark: SparkSession, config: dict) -> None:
    """Transform NCD diagnoses data."""
    
    omrs_obs = read_table(spark, config, "omrs_obs")
    
    diagnosis_concepts = [
        "Diabetes mellitus",
        "Hypertension",
        "Asthma",
        "Epilepsy",
        "Mental health diagnosis",
        "Congestive heart failure",
        "Chronic kidney disease",
    ]
    
    diagnoses = omrs_obs.filter(
        col("concept").isin(diagnosis_concepts)
    ).select(
        col("person_id").alias("patient_id"),
        col("concept").alias("diagnosis"),
        to_date(col("obs_datetime")).alias("diagnosis_date"),
        col("location")
    ).distinct()
    
    write_table(diagnoses, config, "mw_ncd_diagnoses")
    print(f"Successfully transformed {diagnoses.count()} NCD diagnoses")


def transform_diabetes_hypertension_followup(spark: SparkSession, config: dict) -> None:
    """Transform diabetes/hypertension followup data."""
    
    omrs_encounter = read_table(spark, config, "omrs_encounter")
    omrs_obs = read_table(spark, config, "omrs_obs")
    
    dh_followup_encounters = omrs_encounter.filter(
        col("encounter_type") == "DIABETES HYPERTENSION FOLLOWUP"
    )
    
    base = dh_followup_encounters.select(
        col("encounter_id"),
        col("patient_id"),
        to_date(col("encounter_datetime")).alias("visit_date"),
        col("location")
    )
    
    concepts = [
        ("Systolic blood pressure", "systolic_bp", "numeric"),
        ("Diastolic blood pressure", "diastolic_bp", "numeric"),
        ("Weight (kg)", "weight", "numeric"),
        ("Height (cm)", "height", "numeric"),
        ("Blood sugar", "blood_sugar", "numeric"),
        ("HbA1c", "hba1c", "numeric"),
        ("Appointment date", "next_appointment_date", "datetime"),
        ("Diabetes medication", "diabetes_medication", "coded"),
        ("Hypertension medication", "hypertension_medication", "coded"),
    ]
    
    result = base
    for concept_name, output_col, value_type in concepts:
        concept_obs = omrs_obs.filter(col("concept") == concept_name)
        if value_type == "coded":
            concept_obs = concept_obs.select(
                col("encounter_id"),
                col("value_coded").alias(output_col)
            )
        elif value_type == "numeric":
            concept_obs = concept_obs.select(
                col("encounter_id"),
                col("value_numeric").alias(output_col)
            )
        elif value_type == "datetime":
            concept_obs = concept_obs.select(
                col("encounter_id"),
                col("value_datetime").alias(output_col)
            )
        result = result.join(concept_obs, "encounter_id", "left")
    
    mw_diabetes_hypertension_followup = result.withColumn(
        "diabetes_hypertension_followup_id",
        monotonically_increasing_id() + 1
    ).drop("encounter_id")
    
    write_table(mw_diabetes_hypertension_followup, config, "mw_diabetes_hypertension_followup")
    print(f"Successfully transformed {mw_diabetes_hypertension_followup.count()} diabetes/hypertension followup visits")


def transform_diabetes_hypertension_initial(spark: SparkSession, config: dict) -> None:
    """Transform diabetes/hypertension initial visit data."""
    
    omrs_encounter = read_table(spark, config, "omrs_encounter")
    omrs_obs = read_table(spark, config, "omrs_obs")
    
    dh_initial_encounters = omrs_encounter.filter(
        col("encounter_type") == "DIABETES HYPERTENSION INITIAL"
    )
    
    base = dh_initial_encounters.select(
        col("encounter_id"),
        col("patient_id"),
        to_date(col("encounter_datetime")).alias("visit_date"),
        col("location")
    )
    
    concepts = [
        ("Systolic blood pressure", "systolic_bp", "numeric"),
        ("Diastolic blood pressure", "diastolic_bp", "numeric"),
        ("Weight (kg)", "weight", "numeric"),
        ("Height (cm)", "height", "numeric"),
        ("Blood sugar", "blood_sugar", "numeric"),
        ("HbA1c", "hba1c", "numeric"),
        ("Diabetes diagnosis date", "diabetes_diagnosis_date", "datetime"),
        ("Hypertension diagnosis date", "hypertension_diagnosis_date", "datetime"),
        ("Family history of diabetes", "family_history_diabetes", "coded"),
        ("Family history of hypertension", "family_history_hypertension", "coded"),
    ]
    
    result = base
    for concept_name, output_col, value_type in concepts:
        concept_obs = omrs_obs.filter(col("concept") == concept_name)
        if value_type == "coded":
            concept_obs = concept_obs.select(
                col("encounter_id"),
                col("value_coded").alias(output_col)
            )
        elif value_type == "numeric":
            concept_obs = concept_obs.select(
                col("encounter_id"),
                col("value_numeric").alias(output_col)
            )
        elif value_type == "datetime":
            concept_obs = concept_obs.select(
                col("encounter_id"),
                col("value_datetime").alias(output_col)
            )
        result = result.join(concept_obs, "encounter_id", "left")
    
    mw_diabetes_hypertension_initial = result.drop("encounter_id")
    
    write_table(mw_diabetes_hypertension_initial, config, "mw_diabetes_hypertension_initial")
    print(f"Successfully transformed {mw_diabetes_hypertension_initial.count()} diabetes/hypertension initial visits")


def main():
    parser = argparse.ArgumentParser(description="Transform NCD data")
    parser.add_argument("--conn", required=True, help="Database connection name")
    parser.add_argument("--key-prefix", type=int, required=True, help="Key prefix for IDs")
    args = parser.parse_args()
    
    spark = SparkSession.builder \
        .appName("TransformMWNCD") \
        .config("spark.jars", "/opt/spark/jars/mysql-connector-java.jar") \
        .getOrCreate()
    
    try:
        config = get_connection_config(args.conn)
        
        transform_ncd_register(spark, config)
        transform_ncd_visits(spark, config)
        transform_ncd_diagnoses(spark, config)
        transform_diabetes_hypertension_followup(spark, config)
        transform_diabetes_hypertension_initial(spark, config)
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
