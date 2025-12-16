# APZU ETL - Spark Jobs

This directory contains Apache Spark jobs for the APZU ETL pipeline, handling complex transformations and SQL Server synchronization.

## Jobs

### sqlserver_sync.py

Synchronizes data from MySQL warehouse databases (Upper Neno and Lower Neno) to the consolidated SQL Server reporting database.

**Replaces**: `jobs/refresh-sqlserver.yml` (sqlserver-bulk-import job type)

**Usage**:
```bash
spark-submit sqlserver_sync.py \
    --upper-neno-url jdbc:mysql://host:port/db \
    --lower-neno-url jdbc:mysql://host:port/db \
    --sqlserver-url jdbc:sqlserver://host:port;databaseName=db
```

**Options**:
- `--upper-neno-url`: Upper Neno MySQL JDBC URL (required)
- `--lower-neno-url`: Lower Neno MySQL JDBC URL (required)
- `--sqlserver-url`: SQL Server JDBC URL (required)
- `--tables`: Specific tables to sync (optional, default: all)
- `--parallel`: Number of parallel table syncs (optional, default: 4)

### complex_transformations.py

Handles complex transformations that are better suited for Spark than dbt, including:
- Complex window functions
- Large-scale data processing
- Cross-database operations

**Replaces**:
- `create_last_art_outcome_at_facility` stored procedure
- `create_hiv_cohort` stored procedure
- `create_pepfar_cohort_disaggregated` stored procedure

**Usage**:
```bash
spark-submit complex_transformations.py \
    --jdbc-url jdbc:mysql://host:port/db \
    --start-date 2024-01-01 \
    --end-date 2024-03-31 \
    --output-path /path/to/output
```

**Options**:
- `--jdbc-url`: MySQL JDBC URL (required)
- `--start-date`: Start date for cohort analysis (required)
- `--end-date`: End date for cohort analysis (required)
- `--location`: Location filter (optional)
- `--output-path`: Output path for Parquet files (required)

## Setup

### Prerequisites

- Apache Spark 3.x
- Python 3.8+
- JDBC drivers:
  - MySQL Connector/J 8.x
  - Microsoft JDBC Driver for SQL Server 12.x

### Installation

1. Download JDBC drivers:
   ```bash
   # MySQL driver
   wget https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar
   
   # SQL Server driver
   wget https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar
   ```

2. Place drivers in Spark jars directory:
   ```bash
   cp *.jar $SPARK_HOME/jars/
   ```

### Configuration

Set the following environment variables:

```bash
export SPARK_HOME=/opt/spark
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk
```

## Tables Synced

The `sqlserver_sync.py` job syncs the following tables:

### ART Program
- mw_art_followup
- mw_art_initial
- mw_art_regimen
- mw_art_regimen_changes
- mw_art_register
- mw_art_viral_load
- mw_art_visits

### NCD Program
- mw_asthma_followup, mw_asthma_initial
- mw_chf_followup, mw_chf_initial
- mw_ckd_followup, mw_ckd_initial
- mw_diabetes_hypertension_followup, mw_diabetes_hypertension_initial
- mw_epilepsy_followup, mw_epilepsy_initial
- mw_mental_health_followup, mw_mental_health_initial
- mw_ncd_diagnoses, mw_ncd_register, mw_ncd_visits

### EID Program
- mw_eid_followup, mw_eid_initial
- mw_eid_register, mw_eid_visits
- mw_eid_lab_tests

### Other Programs
- Nutrition: mw_nutrition_*
- PDC: mw_pdc_*
- POC: mw_poc_*
- TB: mw_tb_*
- Sickle Cell: mw_sickle_cell_disease_*

### Core Tables
- mw_patient
- mw_lab_tests
- omrs_* (staging tables)

## Performance Tuning

### Spark Configuration

```python
spark = SparkSession.builder \
    .config('spark.driver.memory', '4g') \
    .config('spark.executor.memory', '8g') \
    .config('spark.executor.cores', '4') \
    .config('spark.sql.adaptive.enabled', 'true') \
    .config('spark.sql.adaptive.coalescePartitions.enabled', 'true') \
    .config('spark.sql.shuffle.partitions', '200') \
    .getOrCreate()
```

### JDBC Tuning

```python
jdbc_props = {
    'fetchsize': '10000',  # Rows per fetch
    'batchsize': '10000',  # Rows per batch write
}
```

## Troubleshooting

### Common Issues

1. **OutOfMemoryError**: Increase driver/executor memory
2. **Connection timeout**: Check network connectivity and firewall rules
3. **JDBC driver not found**: Ensure drivers are in Spark classpath

### Logging

Enable debug logging:
```python
spark.sparkContext.setLogLevel('DEBUG')
```

View logs:
```bash
# Driver logs
cat $SPARK_HOME/logs/spark-*.out

# Executor logs (YARN)
yarn logs -applicationId <app_id>
```

## Development

### Running Locally

```bash
# Set up local Spark
export SPARK_HOME=/opt/spark
export PATH=$PATH:$SPARK_HOME/bin

# Run job
spark-submit --master local[4] sqlserver_sync.py \
    --upper-neno-url jdbc:mysql://localhost:3306/upper_neno \
    --lower-neno-url jdbc:mysql://localhost:3306/lower_neno \
    --sqlserver-url "jdbc:sqlserver://localhost:1433;databaseName=reporting"
```

### Testing

```bash
# Run with test data
spark-submit complex_transformations.py \
    --jdbc-url jdbc:mysql://localhost:3306/test_db \
    --start-date 2024-01-01 \
    --end-date 2024-01-31 \
    --output-path /tmp/test_output
```

## License

Apache 2.0 - See LICENSE file in the root directory.
