"""
Spark job to transform EID (Early Infant Diagnosis) data from OpenMRS staging tables.

This job replaces the Pentaho transformations for EID data:
- import-into-mw-eid-initial.ktr
- import-into-mw-eid-followup.ktr
- import-into-mw-eid-register.ktr
- import-into-mw-eid-visits.ktr

Usage:
    spark-submit transform_mw_eid.py \
        --conn upper_neno_reporting \
        --key-prefix 10
"""

import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, max as spark_max, min as spark_min,
    to_date, monotonically_increasing_id, coalesce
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


def transform_eid_register(spark: SparkSession, config: dict) -> None:
    """Transform EID register data."""
    
    omrs_program_enrollment = read_table(spark, config, "omrs_program_enrollment")
    omrs_patient_identifier = read_table(spark, config, "omrs_patient_identifier")
    
    eid_enrollments = omrs_program_enrollment.filter(
        col("program") == "Early Infant Diagnosis Program"
    )
    
    hcc_identifiers = omrs_patient_identifier.filter(
        col("type") == "HCC Number"
    ).select(
        col("patient_id"),
        col("identifier").alias("hcc_number"),
        col("location")
    )
    
    mw_eid_register = eid_enrollments.join(
        hcc_identifiers,
        ["patient_id"],
        "left"
    ).select(
        col("patient_id"),
        col("hcc_number").alias("eid_number"),
        col("date_enrolled").alias("enrollment_date"),
        col("date_completed").alias("completion_date"),
        col("location")
    )
    
    write_table(mw_eid_register, config, "mw_eid_register")
    print(f"Successfully transformed {mw_eid_register.count()} EID register entries")


def transform_eid_visits(spark: SparkSession, config: dict) -> None:
    """Transform EID visits data."""
    
    omrs_encounter = read_table(spark, config, "omrs_encounter")
    
    eid_encounters = omrs_encounter.filter(
        col("encounter_type").isin(["EID_FOLLOWUP", "EID FOLLOWUP", "EID_INITIAL", "EID INITIAL"])
    )
    
    mw_eid_visits = eid_encounters.select(
        col("patient_id"),
        to_date(col("encounter_datetime")).alias("visit_date"),
        col("location"),
        col("encounter_type")
    ).distinct()
    
    write_table(mw_eid_visits, config, "mw_eid_visits")
    print(f"Successfully transformed {mw_eid_visits.count()} EID visits")


def transform_eid_initial(spark: SparkSession, config: dict) -> None:
    """Transform EID initial visit data."""
    
    omrs_encounter = read_table(spark, config, "omrs_encounter")
    omrs_obs = read_table(spark, config, "omrs_obs")
    
    eid_initial_encounters = omrs_encounter.filter(
        col("encounter_type").isin(["EID_INITIAL", "EID INITIAL"])
    )
    
    base = eid_initial_encounters.select(
        col("encounter_id"),
        col("patient_id"),
        to_date(col("encounter_datetime")).alias("visit_date"),
        col("location")
    )
    
    concepts = [
        ("Mother HIV status", "mother_hiv_status", "coded"),
        ("Mother on ART", "mother_on_art", "coded"),
        ("Breast feeding", "breast_feeding", "coded"),
        ("NVP at birth", "nvp_at_birth", "coded"),
        ("Birth weight", "birth_weight", "numeric"),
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
        result = result.join(concept_obs, "encounter_id", "left")
    
    mw_eid_initial = result.drop("encounter_id")
    
    write_table(mw_eid_initial, config, "mw_eid_initial")
    print(f"Successfully transformed {mw_eid_initial.count()} EID initial visits")


def transform_eid_followup(spark: SparkSession, config: dict) -> None:
    """Transform EID followup visit data."""
    
    omrs_encounter = read_table(spark, config, "omrs_encounter")
    omrs_obs = read_table(spark, config, "omrs_obs")
    
    eid_followup_encounters = omrs_encounter.filter(
        col("encounter_type").isin(["EID_FOLLOWUP", "EID FOLLOWUP"])
    )
    
    base = eid_followup_encounters.select(
        col("encounter_id"),
        col("patient_id"),
        to_date(col("encounter_datetime")).alias("visit_date"),
        col("location")
    )
    
    concepts = [
        ("Weight (kg)", "weight", "numeric"),
        ("Height (cm)", "height", "numeric"),
        ("MUAC", "muac", "numeric"),
        ("Breast feeding", "breast_feeding", "coded"),
        ("Appointment date", "next_appointment_date", "datetime"),
        ("CTX given", "ctx_given", "coded"),
        ("NVP given", "nvp_given", "coded"),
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
    
    mw_eid_followup = result.withColumn(
        "eid_followup_visit_id",
        monotonically_increasing_id() + 1
    ).drop("encounter_id")
    
    write_table(mw_eid_followup, config, "mw_eid_followup")
    print(f"Successfully transformed {mw_eid_followup.count()} EID followup visits")


def main():
    parser = argparse.ArgumentParser(description="Transform EID data")
    parser.add_argument("--conn", required=True, help="Database connection name")
    parser.add_argument("--key-prefix", type=int, required=True, help="Key prefix for IDs")
    args = parser.parse_args()
    
    spark = SparkSession.builder \
        .appName("TransformMWEID") \
        .config("spark.jars", "/opt/spark/jars/mysql-connector-java.jar") \
        .getOrCreate()
    
    try:
        config = get_connection_config(args.conn)
        
        transform_eid_register(spark, config)
        transform_eid_visits(spark, config)
        transform_eid_initial(spark, config)
        transform_eid_followup(spark, config)
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
