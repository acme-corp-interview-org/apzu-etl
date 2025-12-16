"""
Spark job to load data from OpenMRS source database to the reporting warehouse.

This job replaces the Pentaho transformations that extract data from OpenMRS
and load it into the warehouse staging tables.

Usage:
    spark-submit load_openmrs_data.py \
        --source-conn upper_neno_openmrs \
        --target-conn upper_neno_reporting \
        --table omrs_patient \
        --key-prefix 10
"""

import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, concat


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


def get_jdbc_url(config: dict, db_type: str = "mysql") -> str:
    """Build JDBC URL from connection configuration."""
    if db_type == "mysql":
        return f"jdbc:mysql://{config['host']}:{config['port']}/{config['database']}"
    elif db_type == "sqlserver":
        return f"jdbc:sqlserver://{config['host']}:{config['port']};databaseName={config['database']}"
    else:
        raise ValueError(f"Unsupported database type: {db_type}")


def load_table(
    spark: SparkSession,
    source_config: dict,
    target_config: dict,
    table_name: str,
    key_prefix: int,
) -> None:
    """Load a table from source to target database with key prefix."""
    
    source_url = get_jdbc_url(source_config, "mysql")
    target_url = get_jdbc_url(target_config, "mysql")
    
    source_df = spark.read.format("jdbc").options(
        url=source_url,
        dbtable=table_name,
        user=source_config["user"],
        password=source_config["password"],
        driver="com.mysql.cj.jdbc.Driver",
    ).load()
    
    id_columns = [c for c in source_df.columns if c.endswith("_id") and c != "uuid"]
    
    for id_col in id_columns:
        if id_col in source_df.columns:
            source_df = source_df.withColumn(
                id_col,
                concat(lit(str(key_prefix)), col(id_col).cast("string")).cast("long")
            )
    
    source_df.write.format("jdbc").options(
        url=target_url,
        dbtable=table_name,
        user=target_config["user"],
        password=target_config["password"],
        driver="com.mysql.cj.jdbc.Driver",
    ).mode("overwrite").save()
    
    print(f"Successfully loaded {source_df.count()} rows into {table_name}")


def main():
    parser = argparse.ArgumentParser(description="Load OpenMRS data to warehouse")
    parser.add_argument("--source-conn", required=True, help="Source connection name")
    parser.add_argument("--target-conn", required=True, help="Target connection name")
    parser.add_argument("--table", required=True, help="Table name to load")
    parser.add_argument("--key-prefix", type=int, required=True, help="Key prefix for IDs")
    args = parser.parse_args()
    
    spark = SparkSession.builder \
        .appName(f"LoadOpenMRSData_{args.table}") \
        .config("spark.jars", "/opt/spark/jars/mysql-connector-java.jar") \
        .getOrCreate()
    
    try:
        source_config = get_connection_config(args.source_conn)
        target_config = get_connection_config(args.target_conn)
        
        load_table(spark, source_config, target_config, args.table, args.key_prefix)
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
