"""
Spark job to transform patient data from OpenMRS staging tables to the mw_patient warehouse table.

This job replaces the Pentaho transformation import-into-mw-patient.ktr.

Usage:
    spark-submit transform_mw_patient.py \
        --conn upper_neno_reporting \
        --key-prefix 10
"""

import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, concat, coalesce, when, max as spark_max,
    row_number, split, trim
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


def transform_patients(spark: SparkSession, config: dict, key_prefix: int) -> None:
    """Transform patient data from staging to warehouse format."""
    
    omrs_patient = read_table(spark, config, "omrs_patient")
    omrs_patient_identifier = read_table(spark, config, "omrs_patient_identifier")
    omrs_relationship = read_table(spark, config, "omrs_relationship")
    
    arv_identifiers = omrs_patient_identifier.filter(
        col("type") == "ARV Number"
    ).select(
        col("patient_id"),
        col("identifier").alias("arv_number"),
        col("location")
    )
    
    hcc_identifiers = omrs_patient_identifier.filter(
        col("type") == "HCC Number"
    ).select(
        col("patient_id"),
        col("identifier").alias("hcc_number"),
        col("location")
    )
    
    chw_window = Window.partitionBy("patient_id").orderBy(col("relationship_id").desc())
    chw_relationships = omrs_relationship.filter(
        col("relationship_type") == "Community Health Worker"
    ).withColumn(
        "rn", row_number().over(chw_window)
    ).filter(
        col("rn") == 1
    ).select(
        col("patient_id"),
        col("related_person").alias("chw")
    )
    
    mw_patient = omrs_patient.alias("p").join(
        arv_identifiers.alias("arv"),
        col("p.patient_id") == col("arv.patient_id"),
        "left"
    ).join(
        hcc_identifiers.alias("hcc"),
        col("p.patient_id") == col("hcc.patient_id"),
        "left"
    ).join(
        chw_relationships.alias("chw"),
        col("p.patient_id") == col("chw.patient_id"),
        "left"
    ).select(
        col("p.patient_id"),
        coalesce(col("arv.arv_number"), col("hcc.hcc_number")).alias("identifier"),
        split(col("p.given_name"), " ").getItem(0).alias("first_name"),
        col("p.family_name").alias("last_name"),
        col("p.gender"),
        col("p.birthdate"),
        col("p.birthdate_estimated"),
        col("p.phone_number"),
        col("p.district"),
        col("p.traditional_authority"),
        col("p.village"),
        col("chw.chw"),
        col("p.dead"),
        col("p.death_date"),
        col("p.uuid").alias("patient_uuid")
    )
    
    write_table(mw_patient, config, "mw_patient")
    
    print(f"Successfully transformed {mw_patient.count()} patients")


def main():
    parser = argparse.ArgumentParser(description="Transform patient data")
    parser.add_argument("--conn", required=True, help="Database connection name")
    parser.add_argument("--key-prefix", type=int, required=True, help="Key prefix for IDs")
    args = parser.parse_args()
    
    spark = SparkSession.builder \
        .appName("TransformMWPatient") \
        .config("spark.jars", "/opt/spark/jars/mysql-connector-java.jar") \
        .getOrCreate()
    
    try:
        config = get_connection_config(args.conn)
        transform_patients(spark, config, args.key_prefix)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
