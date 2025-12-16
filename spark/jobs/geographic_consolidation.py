"""
Spark job for geographic data consolidation.

This job handles the consolidation of data from Upper Neno and Lower Neno
regions, applying the appropriate key prefixes to prevent primary key collisions.

Features:
- Geographic key prefix application (10=Upper Neno, 20=Lower Neno)
- Data deduplication across regions
- Schema validation and alignment
- Incremental and full refresh modes

Usage:
    spark-submit geographic_consolidation.py \
        --mode full \
        --tables "mw_patient,mw_art_followup" \
        --output-path "s3://data-lake/consolidated/"
"""

import argparse
import logging
import os
from dataclasses import dataclass
from typing import List, Optional, Dict, Any

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, lit, concat, when, coalesce,
    current_timestamp, sha2, concat_ws
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


KEY_PREFIXES = {
    "upper_neno": 10,
    "lower_neno": 20,
}

PRIMARY_KEY_COLUMNS = {
    "mw_patient": "patient_id",
    "mw_art_followup": "art_followup_visit_id",
    "mw_art_register": "art_register_id",
    "mw_art_visits": "art_visit_id",
    "mw_eid_register": "eid_register_id",
    "mw_eid_followup": "eid_followup_id",
    "mw_ncd_register": "ncd_register_id",
    "mw_ncd_visits": "ncd_visit_id",
}


@dataclass
class ConsolidationConfig:
    """Configuration for geographic consolidation."""
    mode: str  # 'full' or 'incremental'
    tables: List[str]
    output_path: str
    partition_columns: Optional[List[str]] = None
    dedup_columns: Optional[List[str]] = None


def create_spark_session() -> SparkSession:
    """Create and configure Spark session for consolidation."""
    return (
        SparkSession.builder
        .appName("APZU ETL Geographic Consolidation")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.executor.memory", "4g")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def apply_key_prefix(
    df: DataFrame,
    pk_column: str,
    key_prefix: int
) -> DataFrame:
    """Apply geographic key prefix to primary key column."""
    logger.info(f"Applying key prefix {key_prefix} to column {pk_column}")
    
    return df.withColumn(
        pk_column,
        (lit(key_prefix) * lit(1000000) + col(pk_column)).cast(IntegerType())
    )


def apply_foreign_key_prefixes(
    df: DataFrame,
    fk_columns: List[str],
    key_prefix: int
) -> DataFrame:
    """Apply geographic key prefix to foreign key columns."""
    for fk_col in fk_columns:
        if fk_col in df.columns:
            logger.info(f"Applying key prefix {key_prefix} to FK column {fk_col}")
            df = df.withColumn(
                fk_col,
                when(
                    col(fk_col).isNotNull(),
                    (lit(key_prefix) * lit(1000000) + col(fk_col)).cast(IntegerType())
                ).otherwise(col(fk_col))
            )
    return df


def add_source_metadata(
    df: DataFrame,
    source_region: str,
    key_prefix: int
) -> DataFrame:
    """Add source metadata columns for lineage tracking."""
    return (
        df
        .withColumn("_source_region", lit(source_region))
        .withColumn("_key_prefix", lit(key_prefix))
        .withColumn("_consolidated_at", current_timestamp())
        .withColumn(
            "_row_hash",
            sha2(concat_ws("|", *[col(c) for c in df.columns]), 256)
        )
    )


def deduplicate_records(
    df: DataFrame,
    pk_column: str,
    dedup_columns: Optional[List[str]] = None
) -> DataFrame:
    """Deduplicate records based on primary key or custom columns."""
    if dedup_columns:
        logger.info(f"Deduplicating on columns: {dedup_columns}")
        return df.dropDuplicates(dedup_columns)
    else:
        logger.info(f"Deduplicating on primary key: {pk_column}")
        return df.dropDuplicates([pk_column])


def validate_schema_alignment(
    upper_df: DataFrame,
    lower_df: DataFrame,
    table_name: str
) -> bool:
    """Validate that schemas from both regions are aligned."""
    upper_cols = set(upper_df.columns)
    lower_cols = set(lower_df.columns)
    
    if upper_cols != lower_cols:
        missing_in_upper = lower_cols - upper_cols
        missing_in_lower = upper_cols - lower_cols
        
        logger.warning(f"Schema mismatch for {table_name}:")
        if missing_in_upper:
            logger.warning(f"  Missing in Upper Neno: {missing_in_upper}")
        if missing_in_lower:
            logger.warning(f"  Missing in Lower Neno: {missing_in_lower}")
        
        return False
    
    return True


def align_schemas(
    upper_df: DataFrame,
    lower_df: DataFrame
) -> tuple:
    """Align schemas by adding missing columns with null values."""
    upper_cols = set(upper_df.columns)
    lower_cols = set(lower_df.columns)
    
    all_cols = upper_cols.union(lower_cols)
    
    for col_name in all_cols - upper_cols:
        upper_df = upper_df.withColumn(col_name, lit(None))
    
    for col_name in all_cols - lower_cols:
        lower_df = lower_df.withColumn(col_name, lit(None))
    
    sorted_cols = sorted(all_cols)
    upper_df = upper_df.select(sorted_cols)
    lower_df = lower_df.select(sorted_cols)
    
    return upper_df, lower_df


def consolidate_table(
    spark: SparkSession,
    table_name: str,
    upper_neno_path: str,
    lower_neno_path: str,
    output_path: str,
    mode: str = "full",
    partition_columns: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Consolidate a single table from both regions."""
    result = {
        "table": table_name,
        "status": "success",
        "upper_neno_rows": 0,
        "lower_neno_rows": 0,
        "consolidated_rows": 0,
        "error": None,
    }
    
    try:
        logger.info(f"Starting consolidation for table: {table_name}")
        
        pk_column = PRIMARY_KEY_COLUMNS.get(table_name, "id")
        fk_columns = ["patient_id", "encounter_id", "visit_id"]
        
        upper_df = spark.read.parquet(f"{upper_neno_path}/{table_name}")
        result["upper_neno_rows"] = upper_df.count()
        
        lower_df = spark.read.parquet(f"{lower_neno_path}/{table_name}")
        result["lower_neno_rows"] = lower_df.count()
        
        validate_schema_alignment(upper_df, lower_df, table_name)
        upper_df, lower_df = align_schemas(upper_df, lower_df)
        
        upper_df = apply_key_prefix(upper_df, pk_column, KEY_PREFIXES["upper_neno"])
        upper_df = apply_foreign_key_prefixes(upper_df, fk_columns, KEY_PREFIXES["upper_neno"])
        upper_df = add_source_metadata(upper_df, "upper_neno", KEY_PREFIXES["upper_neno"])
        
        lower_df = apply_key_prefix(lower_df, pk_column, KEY_PREFIXES["lower_neno"])
        lower_df = apply_foreign_key_prefixes(lower_df, fk_columns, KEY_PREFIXES["lower_neno"])
        lower_df = add_source_metadata(lower_df, "lower_neno", KEY_PREFIXES["lower_neno"])
        
        consolidated_df = upper_df.union(lower_df)
        
        consolidated_df = deduplicate_records(consolidated_df, pk_column)
        
        result["consolidated_rows"] = consolidated_df.count()
        
        writer = consolidated_df.write.mode("overwrite" if mode == "full" else "append")
        
        if partition_columns:
            writer = writer.partitionBy(partition_columns)
        
        writer.parquet(f"{output_path}/{table_name}")
        
        logger.info(f"Completed consolidation for {table_name}: {result['consolidated_rows']} rows")
        
    except Exception as e:
        result["status"] = "failed"
        result["error"] = str(e)
        logger.error(f"Failed to consolidate table {table_name}: {e}")
    
    return result


def main():
    """Main entry point for the Spark job."""
    parser = argparse.ArgumentParser(description="Geographic Data Consolidation")
    parser.add_argument(
        "--mode",
        type=str,
        choices=["full", "incremental"],
        default="full",
        help="Consolidation mode",
    )
    parser.add_argument(
        "--tables",
        type=str,
        required=True,
        help="Comma-separated list of tables to consolidate",
    )
    parser.add_argument(
        "--upper-neno-path",
        type=str,
        default="s3://data-lake/upper-neno/",
        help="Path to Upper Neno data",
    )
    parser.add_argument(
        "--lower-neno-path",
        type=str,
        default="s3://data-lake/lower-neno/",
        help="Path to Lower Neno data",
    )
    parser.add_argument(
        "--output-path",
        type=str,
        default="s3://data-lake/consolidated/",
        help="Output path for consolidated data",
    )
    parser.add_argument(
        "--partition-by",
        type=str,
        default=None,
        help="Comma-separated list of partition columns",
    )
    
    args = parser.parse_args()
    
    tables = [t.strip() for t in args.tables.split(",")]
    partition_columns = (
        [c.strip() for c in args.partition_by.split(",")]
        if args.partition_by
        else None
    )
    
    logger.info(f"Starting geographic consolidation for {len(tables)} tables")
    logger.info(f"Mode: {args.mode}")
    
    spark = create_spark_session()
    
    try:
        results = []
        for table in tables:
            result = consolidate_table(
                spark,
                table,
                args.upper_neno_path,
                args.lower_neno_path,
                args.output_path,
                args.mode,
                partition_columns,
            )
            results.append(result)
        
        successful = sum(1 for r in results if r["status"] == "success")
        failed = sum(1 for r in results if r["status"] == "failed")
        total_rows = sum(r["consolidated_rows"] for r in results)
        
        logger.info(f"Consolidation completed: {successful} successful, {failed} failed")
        logger.info(f"Total rows consolidated: {total_rows}")
        
        if failed > 0:
            logger.error("Failed tables:")
            for r in results:
                if r["status"] == "failed":
                    logger.error(f"  - {r['table']}: {r['error']}")
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
