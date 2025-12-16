"""
Spark job to transform ART followup data from OpenMRS staging tables to the mw_art_followup warehouse table.

This job replaces the Pentaho transformation import-into-mw-art-followup.ktr.

Usage:
    spark-submit transform_mw_art_followup.py \
        --conn upper_neno_reporting \
        --key-prefix 10
"""

import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, max as spark_max, first,
    row_number, to_date, monotonically_increasing_id
)
from pyspark.sql.window import Window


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


def pivot_observations(obs_df, encounter_df, concepts: list):
    """Pivot observations from EAV format to wide format."""
    
    base_encounters = encounter_df.select(
        col("encounter_id"),
        col("patient_id"),
        to_date(col("encounter_datetime")).alias("visit_date"),
        col("location")
    )
    
    result = base_encounters
    
    for concept_name, output_col, value_type in concepts:
        concept_obs = obs_df.filter(col("concept") == concept_name)
        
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
        elif value_type == "text":
            concept_obs = concept_obs.select(
                col("encounter_id"),
                col("value_text").alias(output_col)
            )
        elif value_type == "datetime":
            concept_obs = concept_obs.select(
                col("encounter_id"),
                col("value_datetime").alias(output_col)
            )
        
        result = result.join(concept_obs, "encounter_id", "left")
    
    return result


def transform_art_followup(spark: SparkSession, config: dict, key_prefix: int) -> None:
    """Transform ART followup data from staging to warehouse format."""
    
    omrs_encounter = read_table(spark, config, "omrs_encounter")
    omrs_obs = read_table(spark, config, "omrs_obs")
    
    art_followup_encounters = omrs_encounter.filter(
        col("encounter_type").isin(["ART_FOLLOWUP", "ART FOLLOWUP"])
    )
    
    concepts = [
        ("Appointment date", "next_appointment_date", "datetime"),
        ("ART drugs received", "art_drugs_received", "text"),
        ("Pregnant or lactating", "pregnant_or_lactating", "coded"),
        ("TB status", "tb_status", "coded"),
        ("Doses missed", "doses_missed", "numeric"),
        ("Pill count", "pill_count", "numeric"),
        ("No side effects", "no_side_effect", "coded"),
        ("Peripheral neuropathy", "peripheral_neuropathy_side_effect", "coded"),
        ("Hepatitis", "hepatitis_side_effect", "coded"),
        ("Skin rash", "skin_rash_side_effect", "coded"),
        ("Lipodystrophy", "lipodystrophy_side_effect", "coded"),
        ("Other side effect", "other_side_effect", "coded"),
        ("ART regimen", "art_regimen", "text"),
        ("Height (cm)", "height", "numeric"),
        ("Weight (kg)", "weight", "numeric"),
        ("ARVs given", "arvs_given", "numeric"),
        ("ARVs given to", "arvs_given_to", "text"),
        ("CTX 960", "ctx_960", "coded"),
        ("CTX 960 pills", "ctx_960_pills", "numeric"),
        ("INH 300", "inh_300", "coded"),
        ("INH 300 pills", "inh_300_pills", "numeric"),
        ("RFP 150", "rfp_150", "coded"),
        ("RFP 150 pills", "rfp_150_pills", "numeric"),
        ("RFP/INH", "rfp_inh", "coded"),
        ("RFP/INH pills", "rfp_inh_pills", "numeric"),
        ("Pyridoxine", "pyridoxine", "coded"),
        ("Pyridoxine pills", "pyridoxine_pills", "numeric"),
        ("Depo given", "depo_given", "coded"),
        ("Systolic blood pressure", "systolic_bp", "numeric"),
        ("Diastolic blood pressure", "diastolic_bp", "numeric"),
        ("Condoms given", "condoms_given", "coded"),
    ]
    
    mw_art_followup = pivot_observations(omrs_obs, art_followup_encounters, concepts)
    
    mw_art_followup = mw_art_followup.withColumn(
        "art_followup_visit_id",
        monotonically_increasing_id() + 1
    )
    
    final_columns = [
        "art_followup_visit_id", "patient_id", "visit_date", "location",
        "next_appointment_date", "art_drugs_received", "pregnant_or_lactating",
        "tb_status", "doses_missed", "pill_count", "no_side_effect",
        "peripheral_neuropathy_side_effect", "hepatitis_side_effect",
        "skin_rash_side_effect", "lipodystrophy_side_effect", "other_side_effect",
        "art_regimen", "height", "weight", "arvs_given", "arvs_given_to",
        "ctx_960", "ctx_960_pills", "inh_300", "inh_300_pills",
        "rfp_150", "rfp_150_pills", "rfp_inh", "rfp_inh_pills",
        "pyridoxine", "pyridoxine_pills", "depo_given",
        "systolic_bp", "diastolic_bp", "condoms_given"
    ]
    
    mw_art_followup = mw_art_followup.select(
        [col(c) for c in final_columns if c in mw_art_followup.columns]
    )
    
    write_table(mw_art_followup, config, "mw_art_followup")
    
    print(f"Successfully transformed {mw_art_followup.count()} ART followup visits")


def main():
    parser = argparse.ArgumentParser(description="Transform ART followup data")
    parser.add_argument("--conn", required=True, help="Database connection name")
    parser.add_argument("--key-prefix", type=int, required=True, help="Key prefix for IDs")
    args = parser.parse_args()
    
    spark = SparkSession.builder \
        .appName("TransformMWARTFollowup") \
        .config("spark.jars", "/opt/spark/jars/mysql-connector-java.jar") \
        .getOrCreate()
    
    try:
        config = get_connection_config(args.conn)
        transform_art_followup(spark, config, args.key_prefix)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
