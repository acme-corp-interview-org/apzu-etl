# APZU ETL - dbt Project

This dbt project contains the SQL-based transformations for the APZU ETL data warehouse, replacing the legacy Pentaho Data Integration (Kettle) transformations.

## Project Structure

```
dbt/
├── dbt_project.yml          # Project configuration
├── profiles.yml             # Database connection profiles (template)
├── models/
│   ├── staging/             # Raw data extraction from OpenMRS
│   │   ├── sources.yml      # Source definitions
│   │   ├── stg_omrs_patient.sql
│   │   ├── stg_omrs_encounter.sql
│   │   ├── stg_omrs_obs.sql
│   │   └── ...
│   ├── intermediate/        # Intermediate transformations (ephemeral)
│   └── marts/               # Final warehouse tables (mw_*)
│       ├── schema.yml       # Model documentation and tests
│       ├── mw_patient.sql
│       ├── mw_art_followup.sql
│       ├── mw_art_initial.sql
│       ├── mw_art_register.sql
│       └── ...
├── macros/                  # Reusable SQL macros (converted stored procedures)
│   ├── create_age_groups.sql
│   ├── create_hiv_cohort.sql
│   └── create_last_art_outcome_at_facility.sql
├── seeds/                   # Static reference data
└── tests/                   # Custom data tests
```

## Migration from Pentaho

This dbt project replaces the following Pentaho components:

| Pentaho Component | dbt Equivalent |
|-------------------|----------------|
| `import-into-mw-*.ktr` transformations | `models/marts/mw_*.sql` models |
| `import-into-omrs-*.ktr` transformations | `models/staging/stg_omrs_*.sql` models |
| Stored procedures | `macros/*.sql` macros |
| `schema.csv` registry | `schema.yml` documentation |

## Key Concepts

### Key Prefix

The `key_prefix` variable is used to distinguish data from different geographic regions:
- Upper Neno: `key_prefix = 10`
- Lower Neno: `key_prefix = 20`

This prevents primary key collisions when consolidating data.

### MergeJoin Pattern

The Pentaho transformations used a MergeJoin pattern to denormalize OpenMRS's EAV (Entity-Attribute-Value) model. In dbt, this is implemented using CTEs and LEFT JOINs:

```sql
WITH base_encounters AS (
    SELECT patient_id, visit_date, location
    FROM {{ ref('stg_omrs_encounter') }}
    WHERE encounter_type = 'ART_FOLLOWUP'
),

observation_1 AS (
    SELECT patient_id, visit_date, location, value_coded_name as field_1
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Concept Name 1'
),

observation_2 AS (
    SELECT patient_id, visit_date, location, value_numeric as field_2
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Concept Name 2'
)

SELECT
    e.patient_id,
    e.visit_date,
    e.location,
    o1.field_1,
    o2.field_2
FROM base_encounters e
LEFT JOIN observation_1 o1 USING (patient_id, visit_date, location)
LEFT JOIN observation_2 o2 USING (patient_id, visit_date, location)
```

## Setup

### Prerequisites

- Python 3.8+
- dbt-core 1.5+
- dbt-mysql adapter (for MySQL targets)

### Installation

```bash
# Install dbt and MySQL adapter
pip install dbt-core dbt-mysql

# Copy profiles template to dbt directory
cp profiles.yml ~/.dbt/profiles.yml

# Edit profiles with your database credentials
vim ~/.dbt/profiles.yml
```

### Configuration

Set the following environment variables:

```bash
# Warehouse database
export WAREHOUSE_DB_HOST=localhost
export WAREHOUSE_DB_PORT=3306
export WAREHOUSE_DB_NAME=openmrs_warehouse
export WAREHOUSE_DB_USER=root
export WAREHOUSE_DB_PASSWORD=secret

# Upper Neno database
export UPPER_NENO_DB_HOST=localhost
export UPPER_NENO_DB_PORT=3306
export UPPER_NENO_DB_NAME=neno_reporting
export UPPER_NENO_DB_USER=root
export UPPER_NENO_DB_PASSWORD=secret

# Lower Neno database
export LOWER_NENO_DB_HOST=localhost
export LOWER_NENO_DB_PORT=3306
export LOWER_NENO_DB_NAME=lisungwi_reporting
export LOWER_NENO_DB_USER=root
export LOWER_NENO_DB_PASSWORD=secret
```

## Usage

### Running Models

```bash
# Run all models
dbt run

# Run specific model
dbt run --select mw_patient

# Run models with specific key_prefix
dbt run --vars '{"key_prefix": 10}'

# Run staging models only
dbt run --select staging

# Run mart models only
dbt run --select marts
```

### Running Tests

```bash
# Run all tests
dbt test

# Run tests for specific model
dbt test --select mw_patient
```

### Generating Documentation

```bash
# Generate docs
dbt docs generate

# Serve docs locally
dbt docs serve
```

## Development

### Adding a New Model

1. Create the SQL file in the appropriate directory (`staging/`, `intermediate/`, or `marts/`)
2. Add documentation to the corresponding `schema.yml` file
3. Add tests as needed
4. Run `dbt run --select <model_name>` to test

### Converting a Pentaho Transformation

1. Open the `.ktr` file in Pentaho Spoon or a text editor
2. Identify the TableInput steps and their SQL queries
3. Identify the MergeJoin steps and their join keys
4. Create CTEs for each TableInput
5. Create the final SELECT with LEFT JOINs

### Converting a Stored Procedure

1. Open the `.sql` file from `jobs/pentaho/malawi/schema/procedure/`
2. Create a new macro in `macros/`
3. Replace MySQL-specific syntax with Jinja/dbt equivalents
4. Use `{{ ref() }}` for table references
5. Use `{{ var() }}` for parameters

## Troubleshooting

### Common Issues

1. **Connection errors**: Verify database credentials in `~/.dbt/profiles.yml`
2. **Missing tables**: Run staging models before mart models
3. **Key prefix conflicts**: Ensure correct `key_prefix` is set for each target

### Logs

dbt logs are stored in `logs/dbt.log`. Enable debug logging with:

```bash
dbt run --debug
```

## Contributing

1. Create a feature branch
2. Make changes
3. Run tests: `dbt test`
4. Create a pull request

## License

Apache 2.0 - See LICENSE file in the root directory.
