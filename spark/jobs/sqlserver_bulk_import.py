"""
Spark job to bulk import data from MySQL to SQL Server.

This job replaces the Pentaho sqlserver-bulk-import action in refresh-sqlserver.yml.

Usage:
    spark-submit sqlserver_bulk_import.py \
        --source-conn upper_neno_reporting \
        --target-conn consolidated_reporting \
        --table mw_patient
"""

import argparse
import os
from pyspark.sql import SparkSession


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


def bulk_import_to_sqlserver(
    spark: SparkSession,
    source_config: dict,
    target_config: dict,
    table_name: str,
) -> None:
    """Bulk import data from MySQL to SQL Server."""
    
    source_url = get_jdbc_url(source_config, "mysql")
    target_url = get_jdbc_url(target_config, "sqlserver")
    
    source_df = spark.read.format("jdbc").options(
        url=source_url,
        dbtable=table_name,
        user=source_config["user"],
        password=source_config["password"],
        driver="com.mysql.cj.jdbc.Driver",
        fetchsize="10000",
    ).load()
    
    row_count = source_df.count()
    print(f"Read {row_count} rows from {table_name}")
    
    source_df.write.format("jdbc").options(
        url=target_url,
        dbtable=table_name,
        user=target_config["user"],
        password=target_config["password"],
        driver="com.microsoft.sqlserver.jdbc.SQLServerDriver",
        batchsize="10000",
    ).mode("append").save()
    
    print(f"Successfully imported {row_count} rows into {table_name} in SQL Server")


def main():
    parser = argparse.ArgumentParser(description="Bulk import data to SQL Server")
    parser.add_argument("--source-conn", required=True, help="Source MySQL connection name")
    parser.add_argument("--target-conn", required=True, help="Target SQL Server connection name")
    parser.add_argument("--table", required=True, help="Table name to import")
    args = parser.parse_args()
    
    spark = SparkSession.builder \
        .appName(f"SQLServerBulkImport_{args.table}") \
        .config("spark.jars", "/opt/spark/jars/mysql-connector-java.jar,/opt/spark/jars/mssql-jdbc.jar") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
        .getOrCreate()
    
    try:
        source_config = get_connection_config(args.source_conn)
        target_config = get_connection_config(args.target_conn)
        
        bulk_import_to_sqlserver(spark, source_config, target_config, args.table)
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
