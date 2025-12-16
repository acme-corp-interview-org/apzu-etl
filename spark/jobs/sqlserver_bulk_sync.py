"""
Spark job for SQL Server bulk synchronization.

This job replaces the legacy PETL refresh-sqlserver.yml functionality.
It synchronizes data from MySQL warehouses (Upper and Lower Neno) 
to the consolidated SQL Server reporting database.

Features:
- Parallel data extraction from multiple MySQL sources
- Schema management (drop and recreate tables)
- Bulk data loading to SQL Server
- Progress tracking and error handling

Usage:
    spark-submit sqlserver_bulk_sync.py \
        --tables "mw_patient,mw_art_followup" \
        --upper-neno-conn "upper_neno_reporting" \
        --lower-neno-conn "lower_neno_reporting" \
        --target-conn "consolidated_reporting" \
        --max-concurrent 2
"""

import argparse
import logging
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from typing import List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import lit


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class DatabaseConfig:
    """Database connection configuration."""
    host: str
    port: int
    database: str
    user: str
    password: str
    driver: str = "com.mysql.cj.jdbc.Driver"
    
    @property
    def jdbc_url(self) -> str:
        if "mysql" in self.driver.lower():
            return f"jdbc:mysql://{self.host}:{self.port}/{self.database}"
        elif "sqlserver" in self.driver.lower():
            return f"jdbc:sqlserver://{self.host}:{self.port};databaseName={self.database}"
        else:
            raise ValueError(f"Unsupported driver: {self.driver}")


def get_connection_config(conn_name: str) -> DatabaseConfig:
    """Get database connection configuration from environment variables."""
    prefix = conn_name.upper().replace("-", "_")
    
    driver = os.environ.get(f"{prefix}_DRIVER", "com.mysql.cj.jdbc.Driver")
    if "consolidated" in conn_name.lower() or "sqlserver" in conn_name.lower():
        driver = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
    
    return DatabaseConfig(
        host=os.environ.get(f"{prefix}_HOST", "localhost"),
        port=int(os.environ.get(f"{prefix}_PORT", "3306")),
        database=os.environ.get(f"{prefix}_DB", ""),
        user=os.environ.get(f"{prefix}_USER", ""),
        password=os.environ.get(f"{prefix}_PASSWORD", ""),
        driver=driver,
    )


def create_spark_session() -> SparkSession:
    """Create and configure Spark session."""
    return (
        SparkSession.builder
        .appName("APZU ETL SQL Server Sync")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.executor.memory", "4g")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .getOrCreate()
    )


def read_table_from_mysql(
    spark: SparkSession,
    config: DatabaseConfig,
    table_name: str,
    source_name: str
) -> DataFrame:
    """Read a table from MySQL database."""
    logger.info(f"Reading table {table_name} from {source_name}")
    
    df = (
        spark.read
        .format("jdbc")
        .option("url", config.jdbc_url)
        .option("dbtable", table_name)
        .option("user", config.user)
        .option("password", config.password)
        .option("driver", config.driver)
        .option("fetchsize", "10000")
        .load()
    )
    
    df = df.withColumn("_source", lit(source_name))
    
    logger.info(f"Read {df.count()} rows from {table_name} ({source_name})")
    return df


def write_table_to_sqlserver(
    df: DataFrame,
    config: DatabaseConfig,
    table_name: str,
    mode: str = "overwrite"
) -> None:
    """Write a DataFrame to SQL Server."""
    logger.info(f"Writing table {table_name} to SQL Server ({mode} mode)")
    
    (
        df.write
        .format("jdbc")
        .option("url", config.jdbc_url)
        .option("dbtable", table_name)
        .option("user", config.user)
        .option("password", config.password)
        .option("driver", config.driver)
        .option("batchsize", "10000")
        .mode(mode)
        .save()
    )
    
    logger.info(f"Successfully wrote table {table_name} to SQL Server")


def sync_table(
    spark: SparkSession,
    table_name: str,
    upper_neno_config: DatabaseConfig,
    lower_neno_config: DatabaseConfig,
    target_config: DatabaseConfig,
) -> dict:
    """Synchronize a single table from both MySQL sources to SQL Server."""
    result = {
        "table": table_name,
        "status": "success",
        "rows_synced": 0,
        "error": None,
    }
    
    try:
        logger.info(f"Starting sync for table: {table_name}")
        
        upper_df = read_table_from_mysql(
            spark, upper_neno_config, table_name, "upper_neno"
        )
        
        lower_df = read_table_from_mysql(
            spark, lower_neno_config, table_name, "lower_neno"
        )
        
        combined_df = upper_df.union(lower_df)
        
        combined_df = combined_df.drop("_source")
        
        write_table_to_sqlserver(combined_df, target_config, table_name)
        
        result["rows_synced"] = combined_df.count()
        logger.info(f"Completed sync for table: {table_name} ({result['rows_synced']} rows)")
        
    except Exception as e:
        result["status"] = "failed"
        result["error"] = str(e)
        logger.error(f"Failed to sync table {table_name}: {e}")
    
    return result


def sync_tables_parallel(
    spark: SparkSession,
    tables: List[str],
    upper_neno_config: DatabaseConfig,
    lower_neno_config: DatabaseConfig,
    target_config: DatabaseConfig,
    max_concurrent: int = 2,
) -> List[dict]:
    """Synchronize multiple tables in parallel."""
    results = []
    
    with ThreadPoolExecutor(max_workers=max_concurrent) as executor:
        futures = {
            executor.submit(
                sync_table,
                spark,
                table,
                upper_neno_config,
                lower_neno_config,
                target_config,
            ): table
            for table in tables
        }
        
        for future in as_completed(futures):
            table = futures[future]
            try:
                result = future.result()
                results.append(result)
            except Exception as e:
                results.append({
                    "table": table,
                    "status": "failed",
                    "rows_synced": 0,
                    "error": str(e),
                })
    
    return results


def main():
    """Main entry point for the Spark job."""
    parser = argparse.ArgumentParser(description="SQL Server Bulk Sync")
    parser.add_argument(
        "--tables",
        type=str,
        required=True,
        help="Comma-separated list of tables to sync",
    )
    parser.add_argument(
        "--upper-neno-conn",
        type=str,
        default="upper_neno_reporting",
        help="Upper Neno connection name",
    )
    parser.add_argument(
        "--lower-neno-conn",
        type=str,
        default="lower_neno_reporting",
        help="Lower Neno connection name",
    )
    parser.add_argument(
        "--target-conn",
        type=str,
        default="consolidated_reporting",
        help="Target SQL Server connection name",
    )
    parser.add_argument(
        "--max-concurrent",
        type=int,
        default=2,
        help="Maximum concurrent table syncs",
    )
    
    args = parser.parse_args()
    
    tables = [t.strip() for t in args.tables.split(",")]
    logger.info(f"Starting SQL Server sync for {len(tables)} tables")
    
    spark = create_spark_session()
    
    try:
        upper_neno_config = get_connection_config(args.upper_neno_conn)
        lower_neno_config = get_connection_config(args.lower_neno_conn)
        target_config = get_connection_config(args.target_conn)
        
        results = sync_tables_parallel(
            spark,
            tables,
            upper_neno_config,
            lower_neno_config,
            target_config,
            args.max_concurrent,
        )
        
        successful = sum(1 for r in results if r["status"] == "success")
        failed = sum(1 for r in results if r["status"] == "failed")
        total_rows = sum(r["rows_synced"] for r in results)
        
        logger.info(f"Sync completed: {successful} successful, {failed} failed")
        logger.info(f"Total rows synced: {total_rows}")
        
        if failed > 0:
            logger.error("Failed tables:")
            for r in results:
                if r["status"] == "failed":
                    logger.error(f"  - {r['table']}: {r['error']}")
            sys.exit(1)
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
