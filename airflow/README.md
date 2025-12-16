# APZU ETL - Airflow DAGs

This directory contains Apache Airflow DAGs for orchestrating the APZU ETL pipeline, replacing the legacy PETL YAML-based job orchestration.

## DAGs

### apzu_etl_full_refresh.py

Full refresh of the data warehouse. Runs daily and performs:

1. **Upper Neno Refresh**: Extract from OpenMRS, transform with dbt
2. **Lower Neno Refresh**: Extract from OpenMRS, transform with dbt
3. **SQL Server Sync**: Consolidate data from both regions using Spark
4. **Data Quality Checks**: Validate row counts and business logic

**Schedule**: Daily at midnight (`@daily`)

**Replaces**: `jobs/refresh-full.yml`

### apzu_etl_incremental.py

Incremental updates to the data warehouse. Runs every 4 hours and processes only new or changed records.

**Schedule**: Every 4 hours (`0 */4 * * *`)

## Migration from PETL

| PETL Job Type | Airflow Equivalent |
|---------------|-------------------|
| `job-pipeline` | Sequential task dependencies (`>>`) |
| `iterating-job` | TaskGroup with loop or dynamic task mapping |
| `pentaho-job` | BashOperator running dbt |
| `sql-execution` | MySqlOperator or BashOperator |
| `sqlserver-bulk-import` | SparkSubmitOperator |
| `create-table` | dbt model with `materialized='table'` |

## Setup

### Prerequisites

- Apache Airflow 2.5+
- dbt-core 1.5+
- Apache Spark 3.x
- Python 3.8+

### Installation

1. Copy DAGs to Airflow DAGs folder:
   ```bash
   cp dags/*.py $AIRFLOW_HOME/dags/
   ```

2. Set Airflow variables:
   ```bash
   airflow variables set dbt_project_dir /opt/apzu-etl/dbt
   airflow variables set spark_jobs_dir /opt/apzu-etl/spark/jobs
   airflow variables set upper_neno_jdbc_url "jdbc:mysql://host:port/db"
   airflow variables set lower_neno_jdbc_url "jdbc:mysql://host:port/db"
   airflow variables set sqlserver_jdbc_url "jdbc:sqlserver://host:port;databaseName=db"
   ```

3. Configure Airflow connections for databases

### Configuration

The DAGs use the following Airflow variables:

| Variable | Description | Default |
|----------|-------------|---------|
| `dbt_project_dir` | Path to dbt project | `/opt/apzu-etl/dbt` |
| `spark_jobs_dir` | Path to Spark jobs | `/opt/apzu-etl/spark/jobs` |
| `upper_neno_jdbc_url` | Upper Neno MySQL JDBC URL | - |
| `lower_neno_jdbc_url` | Lower Neno MySQL JDBC URL | - |
| `sqlserver_jdbc_url` | SQL Server JDBC URL | - |

## Task Dependencies

### Full Refresh DAG

```
start
  ├── upper_neno_refresh (TaskGroup)
  │     ├── run_staging_models
  │     ├── run_mart_models
  │     ├── run_reporting_models
  │     └── run_tests
  │
  └── lower_neno_refresh (TaskGroup)
        ├── run_staging_models
        ├── run_mart_models
        ├── run_reporting_models
        └── run_tests
              │
              ▼
      sqlserver_sync (TaskGroup)
        └── bulk_sync_tables
              │
              ▼
      data_quality (TaskGroup)
        ├── validate_row_counts
        └── validate_business_logic
              │
              ▼
            end
```

## Monitoring

### Alerts

Email alerts are configured for task failures. Update the `email` parameter in `default_args` to set recipients.

### Logs

Task logs are available in the Airflow UI under each task instance.

### Metrics

Consider integrating with:
- Prometheus/Grafana for metrics
- PagerDuty for on-call alerts
- Slack for notifications

## Troubleshooting

### Common Issues

1. **dbt command not found**: Ensure dbt is installed in the Airflow worker environment
2. **Spark job failures**: Check Spark logs and ensure JDBC drivers are available
3. **Database connection errors**: Verify Airflow connections and variables

### Debugging

Enable debug logging in Airflow:
```python
default_args = {
    ...
    'log_level': 'DEBUG',
}
```

## Development

### Testing DAGs Locally

```bash
# Test DAG syntax
python dags/apzu_etl_full_refresh.py

# Test specific task
airflow tasks test apzu_etl_full_refresh upper_neno_refresh.run_staging_models 2024-01-01
```

### Adding New Tasks

1. Define the task in the appropriate TaskGroup
2. Set task dependencies using `>>` operator
3. Test locally before deploying

## License

Apache 2.0 - See LICENSE file in the root directory.
