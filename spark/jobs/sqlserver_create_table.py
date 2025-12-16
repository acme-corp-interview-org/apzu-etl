"""
Spark job to create a table in SQL Server based on the schema from MySQL.

This job replaces the Pentaho create-table action in refresh-sqlserver.yml.

Usage:
    spark-submit sqlserver_create_table.py \
        --source-conn upper_neno_reporting \
        --target-conn consolidated_reporting \
        --table mw_patient
"""

import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StringType, IntegerType, LongType, DoubleType, 
    DateType, TimestampType, BooleanType, DecimalType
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


def get_jdbc_url(config: dict, db_type: str = "mysql") -> str:
    """Build JDBC URL from connection configuration."""
    if db_type == "mysql":
        return f"jdbc:mysql://{config['host']}:{config['port']}/{config['database']}"
    elif db_type == "sqlserver":
        return f"jdbc:sqlserver://{config['host']}:{config['port']};databaseName={config['database']}"
    else:
        raise ValueError(f"Unsupported database type: {db_type}")


def spark_type_to_sqlserver(spark_type) -> str:
    """Convert Spark data type to SQL Server data type."""
    type_mapping = {
        StringType: "NVARCHAR(MAX)",
        IntegerType: "INT",
        LongType: "BIGINT",
        DoubleType: "FLOAT",
        DateType: "DATE",
        TimestampType: "DATETIME2",
        BooleanType: "BIT",
    }
    
    for spark_t, sql_t in type_mapping.items():
        if isinstance(spark_type, spark_t):
            return sql_t
    
    if isinstance(spark_type, DecimalType):
        return f"DECIMAL({spark_type.precision}, {spark_type.scale})"
    
    return "NVARCHAR(MAX)"


def create_table_in_sqlserver(
    spark: SparkSession,
    source_config: dict,
    target_config: dict,
    table_name: str,
) -> None:
    """Create a table in SQL Server based on MySQL schema."""
    
    source_url = get_jdbc_url(source_config, "mysql")
    
    source_df = spark.read.format("jdbc").options(
        url=source_url,
        dbtable=f"(SELECT * FROM {table_name} LIMIT 0) AS t",
        user=source_config["user"],
        password=source_config["password"],
        driver="com.mysql.cj.jdbc.Driver",
    ).load()
    
    columns = []
    for field in source_df.schema.fields:
        sql_type = spark_type_to_sqlserver(field.dataType)
        null_constraint = "NULL" if field.nullable else "NOT NULL"
        columns.append(f"[{field.name}] {sql_type} {null_constraint}")
    
    columns_sql = ",\n    ".join(columns)
    
    drop_sql = f"IF OBJECT_ID('{table_name}', 'U') IS NOT NULL DROP TABLE {table_name}"
    create_sql = f"""
    CREATE TABLE {table_name} (
        {columns_sql}
    )
    """
    
    target_url = get_jdbc_url(target_config, "sqlserver")
    
    import pyodbc
    conn_str = (
        f"DRIVER={{ODBC Driver 17 for SQL Server}};"
        f"SERVER={target_config['host']},{target_config['port']};"
        f"DATABASE={target_config['database']};"
        f"UID={target_config['user']};"
        f"PWD={target_config['password']}"
    )
    
    with pyodbc.connect(conn_str) as conn:
        cursor = conn.cursor()
        cursor.execute(drop_sql)
        cursor.execute(create_sql)
        conn.commit()
    
    print(f"Successfully created table {table_name} in SQL Server")


def main():
    parser = argparse.ArgumentParser(description="Create table in SQL Server")
    parser.add_argument("--source-conn", required=True, help="Source MySQL connection name")
    parser.add_argument("--target-conn", required=True, help="Target SQL Server connection name")
    parser.add_argument("--table", required=True, help="Table name to create")
    args = parser.parse_args()
    
    spark = SparkSession.builder \
        .appName(f"SQLServerCreateTable_{args.table}") \
        .config("spark.jars", "/opt/spark/jars/mysql-connector-java.jar,/opt/spark/jars/mssql-jdbc.jar") \
        .getOrCreate()
    
    try:
        source_config = get_connection_config(args.source_conn)
        target_config = get_connection_config(args.target_conn)
        
        create_table_in_sqlserver(spark, source_config, target_config, args.table)
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
