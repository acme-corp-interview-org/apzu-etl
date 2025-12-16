# APZU ETL Cloud-Native Migration

This document describes the migration from the legacy Pentaho/PETL stack to a modern cloud-native stack using Apache Airflow, dbt, and Spark.

## Overview

### Current Architecture (Legacy)

```
┌─────────────────────────────────────────────────────────────────┐
│                         PETL (Java)                              │
│                    Orchestration Layer                           │
│              (YAML job definitions, Spring Boot)                 │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Pentaho Data Integration                      │
│                    Transformation Layer                          │
│              (.kjb jobs, .ktr transformations)                   │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                         MySQL                                    │
│                    Warehouse Storage                             │
│              (mw_* tables, stored procedures)                    │
└─────────────────────────────────────────────────────────────────┘
```

### Target Architecture (Cloud-Native)

```
┌─────────────────────────────────────────────────────────────────┐
│                      Apache Airflow                              │
│                    Orchestration Layer                           │
│              (Python DAGs, TaskGroups)                           │
└─────────────────────────────────────────────────────────────────┘
                              │
              ┌───────────────┼───────────────┐
              ▼               ▼               ▼
┌─────────────────┐ ┌─────────────────┐ ┌─────────────────┐
│       dbt       │ │     Spark       │ │     Spark       │
│  Transformations│ │   Complex Ops   │ │  SQL Server Sync│
│   (SQL models)  │ │ (Window funcs)  │ │  (Bulk export)  │
└─────────────────┘ └─────────────────┘ └─────────────────┘
              │               │               │
              └───────────────┼───────────────┘
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│              Cloud SQL + Data Lake                               │
│                    Warehouse Storage                             │
│              (Parquet staging, SQL serving)                      │
└─────────────────────────────────────────────────────────────────┘
```

## Component Mapping

| Legacy Component | Cloud-Native Replacement |
|------------------|--------------------------|
| PETL YAML configs | Airflow DAGs (`airflow/dags/`) |
| Pentaho .ktr files | dbt SQL models (`dbt/models/`) |
| Pentaho .kjb files | Airflow TaskGroups |
| MySQL stored procedures | dbt macros + Spark jobs |
| MySQL warehouse | Cloud SQL + Data Lake |
| SQL Server sync | Spark bulk export |

## Directory Structure

```
apzu-etl/
├── airflow/                    # Airflow orchestration
│   ├── dags/                   # DAG definitions
│   │   ├── apzu_etl_full_refresh.py
│   │   └── apzu_etl_incremental.py
│   └── README.md
│
├── dbt/                        # dbt transformations
│   ├── dbt_project.yml         # Project configuration
│   ├── profiles.yml            # Connection profiles
│   ├── models/
│   │   ├── staging/            # OpenMRS data extraction
│   │   │   ├── sources.yml
│   │   │   ├── stg_omrs_patient.sql
│   │   │   ├── stg_omrs_encounter.sql
│   │   │   └── ...
│   │   └── marts/              # Warehouse tables (mw_*)
│   │       ├── schema.yml
│   │       ├── mw_patient.sql
│   │       ├── mw_art_followup.sql
│   │       └── ...
│   ├── macros/                 # Converted stored procedures
│   │   ├── create_age_groups.sql
│   │   ├── create_hiv_cohort.sql
│   │   └── create_last_art_outcome_at_facility.sql
│   └── README.md
│
├── spark/                      # Spark jobs
│   ├── jobs/
│   │   ├── sqlserver_sync.py
│   │   └── complex_transformations.py
│   └── README.md
│
└── MIGRATION.md                # This file
```

## Migration Phases

### Phase 1: Infrastructure Setup (Completed)
- [x] Create dbt project structure
- [x] Create Airflow DAG definitions
- [x] Create Spark job templates

### Phase 2: Staging Models (In Progress)
- [x] stg_omrs_patient
- [x] stg_omrs_encounter
- [x] stg_omrs_obs
- [x] stg_omrs_patient_identifier
- [x] stg_omrs_program_enrollment
- [ ] Additional staging models as needed

### Phase 3: Mart Models (In Progress)
- [x] mw_patient
- [x] mw_art_followup
- [x] mw_art_initial
- [x] mw_art_register
- [ ] mw_eid_* models
- [ ] mw_ncd_* models
- [ ] mw_tb_* models
- [ ] mw_mental_health_* models
- [ ] mw_nutrition_* models
- [ ] mw_pdc_* models
- [ ] mw_poc_* models

### Phase 4: Stored Procedure Migration (In Progress)
- [x] create_age_groups
- [x] create_hiv_cohort
- [x] create_last_art_outcome_at_facility
- [ ] create_pepfar_cohort_disaggregated
- [ ] Additional procedures

### Phase 5: Testing & Validation (Pending)
- [ ] Row count comparison
- [ ] Checksum validation
- [ ] Business logic validation
- [ ] Parallel run period

### Phase 6: Cutover (Pending)
- [ ] Production deployment
- [ ] Monitoring setup
- [ ] Legacy decommissioning

## Key Concepts

### Key Prefix

The `key_prefix` variable distinguishes data from different geographic regions:
- **Upper Neno**: `key_prefix = 10`
- **Lower Neno**: `key_prefix = 20`

This prevents primary key collisions when consolidating data from multiple sources.

### EAV Denormalization

OpenMRS uses an Entity-Attribute-Value (EAV) model for observations. The ETL denormalizes this into wide tables using the MergeJoin pattern:

**Pentaho Pattern**:
```
TableInput (base encounters) ─┬─ MergeJoin ─┬─ MergeJoin ─── TableOutput
TableInput (observation 1) ───┘             │
TableInput (observation 2) ─────────────────┘
```

**dbt Pattern**:
```sql
WITH base AS (...),
     obs_1 AS (...),
     obs_2 AS (...)
SELECT * FROM base
LEFT JOIN obs_1 USING (patient_id, visit_date, location)
LEFT JOIN obs_2 USING (patient_id, visit_date, location)
```

### Data Flow

```
OpenMRS (Upper Neno) ─┬─→ dbt staging ─→ dbt marts ─┬─→ Spark ─→ SQL Server
OpenMRS (Lower Neno) ─┘                             │
                                                    └─→ Cloud SQL (reporting)
```

## Getting Started

### Prerequisites

- Python 3.8+
- dbt-core 1.5+
- Apache Airflow 2.5+
- Apache Spark 3.x
- MySQL 8.x
- SQL Server 2019+

### Quick Start

1. **Set up dbt**:
   ```bash
   cd dbt
   pip install dbt-core dbt-mysql
   cp profiles.yml ~/.dbt/profiles.yml
   # Edit ~/.dbt/profiles.yml with your credentials
   dbt run
   ```

2. **Set up Airflow**:
   ```bash
   cp airflow/dags/*.py $AIRFLOW_HOME/dags/
   airflow variables set dbt_project_dir /path/to/dbt
   ```

3. **Run Spark jobs**:
   ```bash
   spark-submit spark/jobs/sqlserver_sync.py \
       --upper-neno-url jdbc:mysql://... \
       --lower-neno-url jdbc:mysql://... \
       --sqlserver-url jdbc:sqlserver://...
   ```

## Documentation

- [dbt Project README](dbt/README.md)
- [Airflow DAGs README](airflow/README.md)
- [Spark Jobs README](spark/README.md)

## Contributing

1. Create a feature branch
2. Make changes following the patterns established in this migration
3. Test locally
4. Create a pull request

## License

Apache 2.0 - See LICENSE file.
