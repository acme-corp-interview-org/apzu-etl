# APZU ETL Migration Guide

## Overview

This document describes the migration of the APZU ETL system from the legacy Pentaho/PETL stack to a modern cloud-native architecture using Apache Airflow, dbt, and Spark.

## Architecture Comparison

### Legacy Architecture (Pentaho/PETL)

| Component | Technology | Location |
|-----------|------------|----------|
| Orchestration | PETL YAML configs | `jobs/*.yml` |
| Transformations | Pentaho .ktr files | `jobs/pentaho/malawi/transforms/*.ktr` |
| Jobs | Pentaho .kjb files | `jobs/pentaho/malawi/jobs/*.kjb` |
| Schema | SQL DDL files | `jobs/pentaho/malawi/schema/table/*.sql` |
| Stored Procedures | MySQL procedures | `jobs/pentaho/malawi/schema/procedure/*.sql` |
| Configuration | YAML datasources | `datasources/*.yml` |

### New Architecture (Airflow/dbt/Spark)

| Component | Technology | Location |
|-----------|------------|----------|
| Orchestration | Apache Airflow DAGs | `airflow/dags/*.py` |
| Transformations | dbt SQL models | `dbt/models/**/*.sql` |
| Complex Processing | Spark jobs | `spark/jobs/*.py` |
| Schema | dbt schema definitions | `dbt/models/**/*.yml` |
| Analytics | dbt macros | `dbt/macros/*.sql` |
| Configuration | Environment variables | `airflow/config/*.py` |
| Monitoring | Airflow plugins | `airflow/plugins/*.py` |

## Migration Mapping

### PETL YAML to Airflow DAGs

| Legacy File | New File | Description |
|-------------|----------|-------------|
| `refresh-full.yml` | `apzu_etl_full_refresh_dag.py` | Main orchestration pipeline |
| `refresh-upper-neno.yml` | `apzu_etl_upper_neno_dag.py` | Upper Neno ETL pipeline |
| `refresh-lower-neno.yml` | `apzu_etl_lower_neno_dag.py` | Lower Neno ETL pipeline |
| `refresh-sqlserver.yml` | `apzu_etl_sqlserver_sync_dag.py` | SQL Server synchronization |
| `refresh-derived-mysql-data.yml` | Integrated into regional DAGs | Derived table creation |

### Pentaho Transformations to dbt Models

| Legacy .ktr File | New dbt Model | Description |
|------------------|---------------|-------------|
| `import-into-mw-patient.ktr` | `marts/core/mw_patient.sql` | Patient demographics |
| `import-into-mw-art-register.ktr` | `marts/art/mw_art_register.sql` | ART program enrollment |
| `import-into-mw-art-followup.ktr` | `marts/art/mw_art_followup.sql` | ART follow-up visits |
| `import-into-mw-art-visits.ktr` | `marts/art/mw_art_visits.sql` | ART visit tracking |
| `import-into-mw-eid-register.ktr` | `marts/eid/mw_eid_register.sql` | EID program enrollment |
| `import-into-mw-ncd-register.ktr` | `marts/ncd/mw_ncd_register.sql` | NCD program enrollment |

### Key Pattern Migrations

#### Merge Join Pattern

**Legacy (Pentaho):**
```xml
<step>
  <name>MergeJoin</name>
  <type>MergeJoin</type>
  <join_type>LEFT OUTER</join_type>
  <keys_1><key>patient_id</key></keys_1>
  <keys_2><key>patient_id</key></keys_2>
</step>
```

**New (dbt):**
```sql
{{ pivot_observations('encounters', 'observations', 
    {'Height (cm)': 'height', 'Weight (kg)': 'weight'}) }}
```

#### Geographic Key Prefix

**Legacy (PETL YAML):**
```yaml
warehouse:
  db:
    key_prefix: "10"  # Upper Neno
```

**New (dbt):**
```sql
{{ apply_key_prefix('patient_id') }}
-- Expands to: {{ var('key_prefix') }} * 1000000 + patient_id
```

## Directory Structure

```
apzu-etl/
├── airflow/                    # NEW: Airflow orchestration
│   ├── dags/                   # DAG definitions
│   │   ├── apzu_etl_full_refresh_dag.py
│   │   ├── apzu_etl_upper_neno_dag.py
│   │   ├── apzu_etl_lower_neno_dag.py
│   │   └── apzu_etl_sqlserver_sync_dag.py
│   ├── plugins/                # Custom plugins
│   │   ├── alerts.py           # Alerting functionality
│   │   └── data_quality.py     # Data quality checks
│   └── config/                 # Configuration
│       └── connections.py      # Database connections
├── dbt/                        # NEW: dbt transformations
│   ├── models/
│   │   ├── staging/            # Source data staging
│   │   │   └── openmrs/        # OpenMRS source models
│   │   ├── intermediate/       # Intermediate transformations
│   │   └── marts/              # Final warehouse tables
│   │       ├── core/           # Core tables (mw_patient)
│   │       ├── art/            # ART program tables
│   │       ├── eid/            # EID program tables
│   │       └── ncd/            # NCD program tables
│   ├── macros/                 # Reusable SQL macros
│   ├── seeds/                  # Static reference data
│   ├── tests/                  # Data tests
│   ├── dbt_project.yml         # Project configuration
│   └── profiles.yml            # Connection profiles
├── spark/                      # NEW: Spark jobs
│   └── jobs/
│       ├── sqlserver_bulk_sync.py      # SQL Server sync
│       └── geographic_consolidation.py  # Data consolidation
├── jobs/                       # LEGACY: Pentaho/PETL jobs
│   ├── pentaho/                # Pentaho transformations
│   └── *.yml                   # PETL job definitions
└── MIGRATION.md                # This file
```

## Configuration

### Environment Variables

The new system uses environment variables for configuration instead of YAML datasource files:

```bash
# Upper Neno OpenMRS
export UPPER_NENO_OPENMRS_HOST="localhost"
export UPPER_NENO_OPENMRS_PORT="3306"
export UPPER_NENO_OPENMRS_DB="neno"
export UPPER_NENO_OPENMRS_USER="root"
export UPPER_NENO_OPENMRS_PASSWORD="password"

# Upper Neno Reporting
export UPPER_NENO_REPORTING_HOST="localhost"
export UPPER_NENO_REPORTING_PORT="3306"
export UPPER_NENO_REPORTING_DB="neno_reporting"
export UPPER_NENO_REPORTING_USER="root"
export UPPER_NENO_REPORTING_PASSWORD="password"

# Lower Neno (similar pattern)
export LOWER_NENO_OPENMRS_HOST="localhost"
# ... etc

# Consolidated Reporting (SQL Server)
export CONSOLIDATED_REPORTING_HOST="localhost"
export CONSOLIDATED_REPORTING_PORT="1433"
export CONSOLIDATED_REPORTING_DB="openmrs_reporting"
export CONSOLIDATED_REPORTING_USER="sa"
export CONSOLIDATED_REPORTING_PASSWORD="password"
```

### dbt Profiles

Configure dbt profiles in `dbt/profiles.yml`:

```yaml
apzu_etl:
  target: upper_neno
  outputs:
    upper_neno:
      type: mysql
      server: "{{ env_var('UPPER_NENO_REPORTING_HOST') }}"
      port: "{{ env_var('UPPER_NENO_REPORTING_PORT') | int }}"
      database: "{{ env_var('UPPER_NENO_REPORTING_DB') }}"
      # ... etc
```

## Running the New Pipeline

### Prerequisites

1. **Apache Airflow** (2.x or later)
2. **dbt** (1.x or later) with MySQL adapter
3. **Apache Spark** (3.x or later)
4. **Python** (3.9 or later)

### Installation

```bash
# Install Airflow
pip install apache-airflow[mysql,spark]

# Install dbt
pip install dbt-mysql

# Install Spark dependencies
pip install pyspark
```

### Running Airflow

```bash
# Initialize Airflow database
airflow db init

# Start Airflow webserver
airflow webserver --port 8080

# Start Airflow scheduler
airflow scheduler
```

### Running dbt

```bash
cd dbt

# Test connection
dbt debug --target upper_neno

# Run all models
dbt run --target upper_neno --vars '{"key_prefix": 10}'

# Run tests
dbt test --target upper_neno
```

### Running Spark Jobs

```bash
# SQL Server sync
spark-submit spark/jobs/sqlserver_bulk_sync.py \
    --tables "mw_patient,mw_art_followup" \
    --upper-neno-conn "upper_neno_reporting" \
    --lower-neno-conn "lower_neno_reporting" \
    --target-conn "consolidated_reporting"

# Geographic consolidation
spark-submit spark/jobs/geographic_consolidation.py \
    --mode full \
    --tables "mw_patient,mw_art_followup" \
    --output-path "s3://data-lake/consolidated/"
```

## Monitoring and Alerting

### Airflow UI

Access the Airflow web UI at `http://localhost:8080` to:
- Monitor DAG runs
- View task logs
- Trigger manual runs
- Configure schedules

### Custom Alerts

The `airflow/plugins/alerts.py` module provides:
- Task failure alerts (email/Slack)
- Pipeline completion notifications
- SLA miss notifications

### Data Quality Checks

The `airflow/plugins/data_quality.py` module provides:
- Row count validation
- Null value checks
- Referential integrity checks
- Data freshness validation

## Migration Checklist

- [ ] Set up environment variables for all database connections
- [ ] Install Airflow, dbt, and Spark
- [ ] Configure dbt profiles
- [ ] Test dbt connection to databases
- [ ] Run dbt models for staging layer
- [ ] Run dbt models for marts layer
- [ ] Configure Airflow connections
- [ ] Enable Airflow DAGs
- [ ] Test full pipeline execution
- [ ] Configure alerting (email/Slack)
- [ ] Set up monitoring dashboards
- [ ] Validate data quality
- [ ] Decommission legacy PETL system

## Rollback Plan

If issues are encountered during migration:

1. **Stop Airflow DAGs**: Disable all APZU ETL DAGs in Airflow UI
2. **Restore PETL**: Re-enable the legacy PETL startup jobs in `application.yml`
3. **Verify Data**: Compare data between legacy and new systems
4. **Investigate**: Review Airflow logs and dbt run results

## Support

For questions or issues with the migration:
- Review Airflow logs in the web UI
- Check dbt run logs in `dbt/logs/`
- Review Spark job logs in the Spark UI
- Contact the data engineering team

## References

- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [dbt Documentation](https://docs.getdbt.com/)
- [Apache Spark Documentation](https://spark.apache.org/docs/latest/)
- [Legacy PETL Documentation](https://github.com/PIH/petl)
