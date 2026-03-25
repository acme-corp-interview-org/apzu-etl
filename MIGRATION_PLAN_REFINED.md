# APZU-ETL Migration Plan: PETL + Pentaho/Kettle to Airflow + dbt

## Article Insights Summary

> The following key insights were extracted from [Navigating the Waters of Pentaho Migration](https://medium.com/@sanket.prabhu34/navigating-the-waters-of-pentaho-migration-19bfea30192e) by Sanket Prabhu and applied to the `apzu-etl` codebase:

1. **Airflow + dbt is the recommended target stack** for Pentaho migrations -- the article explicitly validates this combination as best-in-class for replacing Pentaho's orchestration (`.kjb`) and transformation (`.ktr`) layers respectively, which directly aligns with our chosen stack.

2. **Managed Airflow (e.g., MWAA) eliminates operational overhead** -- the article highlights that manual monitoring of Pentaho jobs/transforms is a primary migration driver; a managed Airflow service provides built-in monitoring, auto-scaling workers, and alerting that PETL lacks.

3. **dbt's SQL-first approach maps naturally to Pentaho's `TableInput` SQL** -- our 85 `.ktr` files each contain SQL `SELECT` statements inside `TableInput` steps that can be directly extracted and wrapped as dbt `SELECT` models with CTEs replacing `MergeJoin` chains.

4. **A POC-first approach is critical** -- the article recommends proving the Airflow+dbt combination on a representative subset before committing to full migration, which validates our Phase 1 proof-of-concept session strategy.

5. **Lean, parameterized pipelines via Jinja templating** -- Airflow's Jinja engine can replace PETL's `${variable}` parameter substitution (e.g., `key_prefix`, datasource credentials), and dbt's Jinja macros can replace Pentaho's variable-driven SQL.

6. **Plug-in integration matters for the consolidation layer** -- the article notes Airflow's native integration with data services; for our SQL Server consolidation step (`refresh-sqlserver.yml` iterating over 89 tables), we should leverage Airflow's `MsSqlOperator` or dbt's `UNION ALL` strategy.

7. **Extensibility through custom operators** -- for any Pentaho steps that don't map cleanly to dbt SQL (e.g., the `create-schema.ktr` DDL operations, `lookup_location` table creation), custom Airflow operators or dbt macros provide escape hatches.

8. **Data governance and testing are first-class in dbt** -- the article emphasizes dbt's built-in assertion tests and documentation as a significant upgrade over Pentaho's lack of native data quality checks; this addresses a major gap in the current pipeline.

9. **Documentation and lineage come free with dbt** -- the article highlights dbt's auto-generated documentation and data lineage graphs, which will replace our need to manually trace `.ktr` XML to understand data flow.

10. **Cloud-managed services reduce operational risk** -- the article's core thesis is that migration from Pentaho should target cloud-managed tooling to eliminate the manual monitoring burden, which directly applies to our PETL → Airflow transition.

---

## Current System Inventory

| Component | Count | Location |
|-----------|-------|----------|
| Pentaho transforms (`.ktr`) | 85 | `jobs/pentaho/malawi/transforms/` |
| Pentaho jobs (`.kjb`) | 3 | `jobs/pentaho/malawi/jobs/` |
| PETL job definitions (`.yml`) | 6 | `jobs/` |
| Table DDL scripts | 82 | `jobs/pentaho/malawi/schema/table/` |
| Stored procedures | 50 | `jobs/pentaho/malawi/schema/procedure/` |
| SQL functions | 11 | `jobs/pentaho/malawi/schema/function/` |
| Datasource configs | 5 | `datasources/` |
| SQL Server target tables | 89 | `refresh-sqlserver.yml` iterations |
| Schema registry entries | 143 | `schema.csv` |

### Execution Flow (Current)

```
refresh-full.yml (job-pipeline, serial)
  |
  +-- refresh-upper-neno.yml
  |     +-- pentaho-job: refresh-warehouse.kjb (key_prefix=10)
  |     |     +-- create-schema.kjb -> create-schema.ktr (DDL)
  |     |     +-- load-malawi-data.kjb -> 85 .ktr transforms
  |     +-- iterating-job: refresh-derived-mysql-data.yml
  |           +-- mw_art_regimen_changes (SQL execution)
  |
  +-- refresh-lower-neno.yml
  |     +-- pentaho-job: refresh-warehouse.kjb (key_prefix=20)
  |     +-- iterating-job: refresh-derived-mysql-data.yml
  |
  +-- refresh-sqlserver.yml
        +-- iterating-job over 89 tables:
              +-- create-table (DDL from upperNenoReporting schema)
              +-- sqlserver-bulk-import from upperNenoReporting
              +-- sqlserver-bulk-import from lowerNenoReporting
```

---

## Phase 0 -- Build Playbook (Session #1)

**Goal**: Produce a structured inventory and canonical conversion patterns.

### Tasks

1. Parse all 85 `.ktr` files into a structured inventory:
   - Transform name, SQL queries (from `<sql>` tags inside `<TableInput>`), join chain (`<MergeJoin>` steps), target table (`<TableOutput>`)
   - Identify which `.ktr` files use the common pattern (multiple `TableInput` -> `MergeJoin` chain -> `TableOutput`) vs. special patterns

2. Map Pentaho execution order from `refresh-warehouse.kjb`:
   - `create-schema.kjb` -> `create-schema.ktr` (DDL: drop/create all tables + functions + procedures from `schema.csv`)
   - `load-malawi-data.kjb` -> sequential execution of ~85 `.ktr` transforms

3. Map stored procedure dependency tree:
   - Foundation: `create_age_groups`, `create_weight_groups`, `create_tb_age_groups`, `create_age_groups_for_tpt`
   - Outcome: 16 `create_last_*_outcome*` procedures (use MySQL `@r`/`@u` session variables for `ROW_NUMBER()` emulation)
   - Cohort: `create_hiv_cohort` (calls `create_last_art_outcome_at_facility`), `create_chronic_care_outcome`
   - Reporting: MOH (`create_moh_*`), PEPFAR (`create_pepfar_*`), Active lists (`create_rpt_active_*`), IC3/MH data, trace criteria, appt alerts
   - Survival analysis: `create_survival_analysis`, `create_survival_analysis_option_b`

4. Map SQL function dependency tree:
   - `get_regimen`, `get_regimen_start` (used in ART transforms/procedures)
   - `first_date_no_breastfeeding`, `first_test_result_by_date_entered`, `latest_test_result_by_date_entered`
   - Visit-latest functions: `latest_asthma_visit`, `latest_diabetes_htn_visit`, `latest_epilepsy_visit`, `latest_mental_health_visit`
   - `get_parent_health_facility`, `latest_test_result_by_sample_date`

5. Document the canonical `.ktr` -> dbt conversion pattern

6. `[NEW from article]` **Create a tool/automation comparison matrix**: Document which Pentaho features map to which Airflow/dbt features (TableInput -> dbt source/model, MergeJoin -> CTE JOIN, TableOutput -> dbt materialization, .kjb orchestration -> Airflow DAG, PETL parameters -> Airflow Variables + dbt vars)

7. `[NEW from article]` **Produce a monitoring requirements document**: Catalog all current manual monitoring touchpoints in the PETL+Pentaho pipeline that will be replaced by Airflow's built-in monitoring, alerting, and retry capabilities

8. Produce a playbook markdown file

---

## Phase 1 -- Scaffolding + Proof of Concept (Sessions #2-4)

**Goal**: Validate the Airflow+dbt architecture on representative transforms before bulk conversion.

### Session #2: dbt Project Init + Source Definitions

- Initialize dbt project (`dbt init apzu_etl`)
- Configure `profiles.yml` for MySQL warehouse connections (Upper Neno, Lower Neno)
- Define dbt sources for the 10 `omrs_*` tables currently loaded by PETL:
  - `omrs_encounter`, `omrs_encounter_provider`, `omrs_obs`, `omrs_obs_group`
  - `omrs_patient`, `omrs_patient_identifier`, `omrs_program_enrollment`, `omrs_program_state`
  - `omrs_relationship`, `omrs_visit`
- Create `key_prefix` macro (10=Upper Neno, 20=Lower Neno) to replace `warehouse.db.key_prefix` parameter
- `[NEW from article]` **Add dbt source freshness checks** on all `omrs_*` sources using `loaded_at_field` (e.g., `date_changed` or `date_created` columns) to replace manual monitoring of source data availability
- `[NEW from article]` **Set up dbt documentation generation** (`dbt docs generate` + `dbt docs serve`) as part of the project scaffold to provide data lineage from day one
- Create `lookup_location` seed or model (referenced by `create_last_art_outcome_at_facility` and other procedures)

### Session #3: Proof-of-Concept Transform Conversion

- Convert `import-into-mw-patient.ktr` as first POC:
  - Extract SQL from `<TableInput>` XML steps
  - Replace `MergeJoin` chain with CTE-based JOINs
  - Create `mw_patient.sql` dbt model with `{{ config(materialized='table') }}`
  - Add `schema.yml` with column descriptions and basic tests
- Convert `import-into-mw-art-followup.ktr` as second POC (complex transform with many joined observations)
- `[UPDATED from article]` **Add comprehensive dbt tests for POC models**:
  - `unique` and `not_null` tests on `patient_id` composite keys
  - `accepted_values` tests for categorical columns (e.g., gender, encounter_type)
  - `relationships` tests to validate foreign keys back to `omrs_*` sources
  - Custom data tests comparing row counts against existing Pentaho-loaded tables
- `[NEW from article]` **Run parallel comparison**: Execute both Pentaho and dbt for the POC models, compare row counts and checksums to validate correctness before proceeding

### Session #4: Airflow DAG Skeleton

- Create Airflow DAG mirroring `refresh-full.yml` structure:
  ```
  refresh_full_dag
    |
    +-- [TaskGroup] refresh_upper_neno
    |     +-- dbt_run_sources (omrs_* tables)
    |     +-- dbt_run_transforms (mw_* models)
    |     +-- dbt_run_derived (mw_art_regimen_changes)
    |
    +-- [TaskGroup] refresh_lower_neno
    |     +-- (same structure, different connection)
    |
    +-- [TaskGroup] refresh_sqlserver
          +-- dbt_run_consolidation (UNION ALL models)
  ```
- Configure Airflow connections for all 5 datasources (`upperNenoOpenmrs`, `lowerNenoOpenmrs`, `upperNenoReporting`, `lowerNenoReporting`, `consolidatedReporting`)
- `[UPDATED from article]` **Add Airflow monitoring features**:
  - SLA miss callbacks on critical tasks
  - Email/Slack alerting on task failures
  - Retry policies (`retries=3, retry_delay=timedelta(minutes=5)`) mirroring PETL's behavior
  - Task-level timeouts to detect hung transforms
- `[NEW from article]` **Implement parameterized DAG using Airflow Variables/Jinja**: Replace PETL's `${variable}` substitution pattern with Airflow's native Jinja templating for `key_prefix`, database credentials, and `pih.country`
- `[NEW from article]` **Add `dbt source freshness` as a pre-flight task** at the start of each DAG run to verify OpenMRS source data is current before starting the ETL

---

## Phase 2 -- Bulk Transform Conversion (Sessions #5-10, parallel)

**Goal**: Convert all 85 `.ktr` transforms to dbt models. All 6 sessions can run in parallel since transforms are independent.

### Conversion Pattern (canonical)

For each `.ktr` file:
1. **Parse XML**: Extract `<TableInput>` SQL queries, `<MergeJoin>` join keys/types, `<TableOutput>` target table
2. **Extract SQL**: Lift the SQL `SELECT` statements from each `TableInput` step
3. **Compose dbt model with CTEs**: Each `TableInput` becomes a CTE, `MergeJoin LEFT OUTER` becomes `LEFT JOIN` between CTEs, final `SELECT` writes to the target table
4. **Add `schema.yml`**: Column descriptions, basic tests (`unique`, `not_null`, `accepted_values`, `relationships`)
5. **Add tests**: Row-count comparison test against existing table, null-check tests on required fields

### `[UPDATED from article]` Enhanced Conversion Pattern

6. **Add dbt documentation**: Each model gets a `description` in `schema.yml` explaining its business purpose (e.g., "ART follow-up visit data including regimen, appointment dates, and vitals")
7. **Tag models by domain**: Use dbt tags (`tags: ['hiv', 'art']`) for selective execution and documentation filtering
8. **Add data quality assertions**: Use `dbt_utils` or `dbt_expectations` packages for advanced data quality checks beyond basic column tests

### Session #5: HIV/ART Domain (14 transforms)

| Transform | Target Table | Complexity |
|-----------|-------------|------------|
| `import-into-mw-patient.ktr` | `mw_patient` | Medium (many joins) |
| `import-into-mw-art-followup.ktr` | `mw_art_followup` | High (20+ observations) |
| `import-into-mw-art-followup-testing.ktr` | `mw_art_followup_testing` | Medium |
| `import-into-mw-art-initial.ktr` | `mw_art_initial` | Medium |
| `import-into-mw-art-register.ktr` | `mw_art_register` | Low |
| `import-into-mw-art-visits.ktr` | `mw_art_visits` | Low |
| `import-into-mw-art-trace.ktr` | `mw_art_trace` | Low |
| `import-into-art-viral-load.ktr` | `mw_art_viral_load` | Medium |
| `art-regimen.ktr` | `mw_art_regimen` | Low |
| `import-into-mw-pre-art-register.ktr` | `mw_pre_art_register` | Low |
| `import-into-mw-pre-art-visits.ktr` | `mw_pre_art_visits` | Low |
| `import-into-mw-eid-register.ktr` | `mw_eid_register` | Low |
| `import-into-mw-eid-visits.ktr` | `mw_eid_visits` | Low |
| `import-into-mw-teen-club-followup.ktr` | `mw_teen_club_followup` | Low |

### Session #6: EID + Lab Tests Domain (7 transforms)

| Transform | Target Table | Complexity |
|-----------|-------------|------------|
| `import-into-mw-eid-followup.ktr` | `mw_eid_followup` | High |
| `import-into-mw-eid-initial.ktr` | `mw_eid_initial` | Medium |
| `import-into-mw-eid-lab-test.ktr` | `mw_eid_lab_tests` | Medium |
| `import-into-mw-eid-trace.ktr` | `mw_eid_trace` | Low |
| `import-lab-tests-hiv.ktr` | `mw_lab_tests` | Medium |
| `import-lab-tests-viral-load.ktr` | `mw_lab_tests` (append) | Medium |
| `import-into-mw-teen-club-intake-survey.ktr` | `mw_teen_club_intake_survey` | Low |

### Session #7: NCD Domain (12 transforms)

| Transform | Target Table | Complexity |
|-----------|-------------|------------|
| `import-into-mw-ncd-diagnoses.ktr` | `mw_ncd_diagnoses` | Medium |
| `import-into-mw-ncd-visits.ktr` | `mw_ncd_visits` | Low |
| `import-into-mw-ncd-register.ktr` | `mw_ncd_register` | Low |
| `import-into-mw-ncd-other-followup.ktr` | `mw_ncd_other_followup` | Medium |
| `import-into-mw-ncd-other-initial.ktr` | `mw_ncd_other_initial` | Medium |
| `import-into-mw-diabetes-hypertension-followup.ktr` | `mw_diabetes_hypertension_followup` | High |
| `import-into-mw-diabetes-hypertension-initial.ktr` | `mw_diabetes_hypertension_initial` | Medium |
| `import-into-mw-diabetes-hypertension-annual-lab-tests.ktr` | `mw_diabetes_hypertension_annual_lab_tests` | Medium |
| `import-into-mw-asthma-followup.ktr` | `mw_asthma_followup` | Medium |
| `import-into-mw-asthma-initial.ktr` | `mw_asthma_initial` | Medium |
| `import-into-mw-chf-followup.ktr` | `mw_chf_followup` | Medium |
| `import-into-mw-chf-initial.ktr` | `mw_chf_initial` | Medium |

### Session #8: Nutrition Domain (8 transforms)

| Transform | Target Table | Complexity |
|-----------|-------------|------------|
| `import-into-mw-nutrition-adult-followup.ktr` | `mw_nutrition_adult_followup` | Medium |
| `import-into-mw-nutrition-adult-initial.ktr` | `mw_nutrition_adult_initial` | Medium |
| `import-into-mw-nutrition-infant-followup.ktr` | `mw_nutrition_infant_followup` | Medium |
| `import-into-mw-nutrition-infant-initial.ktr` | `mw_nutrition_infant_initial` | Medium |
| `import-into-mw-nutrition-pdc-followup.ktr` | `mw_nutrition_pdc_followup` | Medium |
| `import-into-mw-nutrition-pdc-initial.ktr` | `mw_nutrition_pdc_initial` | Medium |
| `import-into-mw-nutrition-teen-followup.ktr` | `mw_nutrition_teen_followup` | Medium |
| `import-into-mw-nutrition-teen-initial.ktr` | `mw_nutrition_teen_initial` | Medium |

### Session #9: PDC + Sickle Cell + TB Domain (18 transforms)

| Transform | Target Table | Complexity |
|-----------|-------------|------------|
| `import-into-pdc-initial.ktr` | `mw_pdc_initial` | Medium |
| `import-into-pdc-trisomy-21-visits.ktr` | `mw_pdc_trisomy_21_followup` | Medium |
| `import-into-pdc-developmental-delay-visit.ktr` | `mw_pdc_developmental_delay_followup` | Medium |
| `import-into-pdc-other-diagnosis-visits.ktr` | `mw_pdc_other_diagnosis_followup` | Medium |
| `import-into-pdc-history-of-hospitalization.ktr` | `mw_pdc_history_of_hospitalization` | Low |
| `import-into-pdc-cleft-lip-palate-visits.ktr` | `mw_pdc_cleft_lip_palate_followup` | Medium |
| `import-into-pdc-diagnoses.ktr` | `mw_pdc_diagnoses` | Low |
| `import-into-pdc-vision-test.ktr` | `mw_pdc_vision_test` | Low |
| `import-into-pdc-radiology.ktr` | `mw_pdc_radiology` | Low |
| `import-into-pdc-complications.ktr` | `mw_pdc_complications` | Low |
| `import-into-pdc-hearing_test.ktr` | `mw_pdc_hearing_test` | Low |
| `import-into-pdc-visits.ktr` | `mw_pdc_visits` | Low |
| `import-into-mw-pdc-register.ktr` | `mw_pdc_register` | Low |
| `import-into-mw-sickle-cell-disease-initial.ktr` | `mw_sickle_cell_disease_initial` | Medium |
| `import-into-mw-sickle-cell-disease-followup.ktr` | `mw_sickle_cell_disease_followup` | Medium |
| `import-into-mw-sickle-cell-disease-quarterly-screening.ktr` | `mw_sickle_cell_disease_quarterly_screening` | Low |
| `import-into-mw-sickle-cell-disease-annual-screening.ktr` | `mw_sickle_cell_disease_annual_screening` | Low |
| `import-into-mw-sickle-cell-disease-history-of-hospitalization.ktr` | `mw_sickle_cell_disease_history_of_hospitalization` | Low |

### Session #10: POC + TB + Mental Health + Utilities Domain (16 transforms)

| Transform | Target Table | Complexity |
|-----------|-------------|------------|
| `import-into-mw-poc-adherence-counseling.ktr` | `mw_poc_adherence_counseling` | Low |
| `import-into-mw-poc-bp-screening.ktr` | `mw_poc_bp` | Low |
| `import-into-mw-poc-cervical-cancer.ktr` | `mw_poc_cervical_cancer` | Low |
| `import-into-mw-poc-checkin.ktr` | `mw_poc_checkin` | Low |
| `import-into-mw-poc-clinical-plan.ktr` | `mw_poc_clinical_plan` | Low |
| `import-into-mw-poc-eid.ktr` | `mw_poc_eid` | Low |
| `import-into-mw-poc-htc.ktr` | `mw_poc_htc` | Low |
| `import-into-mw-poc-nutrition.ktr` | `mw_poc_nutrition` | Low |
| `import-into-mw-poc-tb-screening.ktr` | `mw_poc_tb_screening` | Low |
| `import-into-mw-poc-viral-load-screening.ktr` | `mw_poc_viral_load_screening` | Low |
| `import-into-mw-tb-initial.ktr` | `mw_tb_initial` | Medium |
| `import-into-mw-tb-followup.ktr` | `mw_tb_followup` | Medium |
| `import-into-mw-tb-post-lung-disease.ktr` | `mw_tb_post_lung_disease` | Low |
| `import-into-mw-tb-test-results.ktr` | `mw_tb_test_results` | Medium |
| `import-into-mental-health-initial.ktr` | `mw_mental_health_initial` | Medium |
| `import-into-mw-mental-health-followup.ktr` | `mw_mental_health_followup` | High |
| `import-into-mw-users.ktr` | `mw_users` | Low |
| `import-into-mw-ckd-followup.ktr` | `mw_ckd_followup` | Medium |
| `import-into-mw-ckd-initial.ktr` | `mw_ckd_initial` | Medium |
| `import-into-mw-epilepsy-followup.ktr` | `mw_epilepsy_followup` | Medium |
| `import-into-mw-epilepsy-initial.ktr` | `mw_epilepsy_initial` | Medium |
| `Most-recent-labs.ktr` | `mw_lab_tests_recent_period` | Medium |
| `most-recent-obs-for-period.ktr` | `mw_last_obs_in_period` | Medium |
| `load-selected-periods-and-concepts.ktr` | `mw_selected_periods` / `mw_concepts_selected` | Low |

> **Note**: Some transforms in Session #10 produce utility/staging tables used by other transforms. The `create-schema.ktr` DDL transform is handled by dbt's native schema management and does not need a separate model.

### `[NEW from article]` Phase 2 Quality Gates

Before proceeding to Phase 3, each session must pass these gates:
- All dbt models compile without errors (`dbt compile`)
- All dbt tests pass (`dbt test`)
- Row count comparison against existing Pentaho-loaded warehouse tables (within 1% tolerance)
- No regression in NULL rates for critical columns (patient_id, visit_date, location)

---

## Phase 3 -- Stored Procedure Conversion (Sessions #11-14, bottom-up)

**Goal**: Convert 50 stored procedures and 11 SQL functions into dbt models/macros/seeds, working bottom-up through the dependency tree.

### Session #11: Foundation Procedures + SQL Functions -> dbt Seeds/Macros

**Seeds** (static reference data):
- `create_age_groups` -> `seeds/age_groups.csv` (40 rows: 20 age bands x 2 genders)
- `create_weight_groups` -> `seeds/weight_groups.csv`
- `create_tb_age_groups` -> `seeds/tb_age_groups.csv`
- `create_age_groups_for_tpt` -> `seeds/age_groups_for_tpt.csv`

**Macros** (reusable SQL logic):
- `create_changed_regimen_list` -> `macros/changed_regimen_list.sql`
- `create_patients_next_appointment` -> `macros/patients_next_appointment.sql`

**dbt Models for SQL Functions** (11 functions -> macros or helper models):
- `get_regimen` -> `macros/get_regimen.sql` (dbt macro)
- `get_regimen_start` -> `macros/get_regimen_start.sql` (dbt macro)
- `get_parent_health_facility` -> `macros/get_parent_health_facility.sql` (dbt macro)
- `first_date_no_breastfeeding` -> `macros/first_date_no_breastfeeding.sql`
- `first_test_result_by_date_entered` -> `macros/first_test_result_by_date_entered.sql`
- `latest_test_result_by_date_entered` -> `macros/latest_test_result_by_date_entered.sql`
- `latest_test_result_by_sample_date` -> `macros/latest_test_result_by_sample_date.sql`
- `latest_asthma_visit` -> `macros/latest_asthma_visit.sql`
- `latest_diabetes_htn_visit` -> `macros/latest_diabetes_htn_visit.sql`
- `latest_epilepsy_visit` -> `macros/latest_epilepsy_visit.sql`
- `latest_mental_health_visit` -> `macros/latest_mental_health_visit.sql`

**Also**: `lookup_location` seed/model (referenced by outcome procedures)

### Session #12: Outcome Procedures -> Intermediate dbt Models

Convert the 16 `create_last_*_outcome*` procedures. These all share a critical pattern: MySQL session variables (`@r`/`@u`) emulating `ROW_NUMBER() OVER(PARTITION BY patient_id ORDER BY start_date DESC)`.

**Key conversion pattern**:
```sql
-- Pentaho/MySQL (current):
SELECT @r:= IF(@u = patient_id, @r + 1, 1) index_desc,
       ..., @u:= patient_id
FROM omrs_program_state, (SELECT @r:=1) AS r, (SELECT @u:=0) AS u
WHERE index_desc = 1

-- dbt/MySQL 8+ (target):
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER(PARTITION BY patient_id ORDER BY start_date DESC, program_state_id DESC) as rn
  FROM omrs_program_state
  WHERE program = 'HIV program' AND start_date <= {{ end_date }}
)
SELECT * FROM ranked WHERE rn = 1
```

**Models** (in `models/intermediate/outcomes/`):
- `int_last_art_outcome_at_facility.sql`
- `int_last_art2_outcome_at_facility.sql`
- `int_last_eid_outcome.sql`
- `int_last_eid_outcome_at_facility.sql`
- `int_last_mental_health_outcome.sql`
- `int_last_mental_health_outcome_at_facility.sql`
- `int_last_mental_program_outcome_at_facility.sql`
- `int_last_ncd_outcome_at_facility.sql`
- `int_last_ncd_outcome_at_facility_without_location.sql`
- `int_last_ncd_outcome_without_mental_at_facility.sql`
- `int_last_pdc_outcome_at_facility.sql`
- `int_last_tb_outcome_at_facility.sql`
- `int_last_tb2_outcome_at_facility.sql`
- `int_chronic_care_outcome.sql`

### `[NEW from article]` Session #12 Pentaho-Specific Gotchas

- **MySQL version requirement**: The `@r`/`@u` session variable pattern works on MySQL 5.x but is unreliable on MySQL 8+. The migration to `ROW_NUMBER() OVER(...)` is not just a cleanup -- it's a correctness fix. Verify target MySQL version supports window functions.
- **Non-deterministic ordering**: The original `@r`/`@u` pattern relies on `ORDER BY` within a subquery, which MySQL does not guarantee. `ROW_NUMBER()` with explicit `OVER(ORDER BY ...)` is deterministic.

### Session #13: Cohort Procedures -> Intermediate Models

**Models** (in `models/intermediate/cohorts/`):
- `int_hiv_cohort.sql` (calls `int_last_art_outcome_at_facility` via `ref()`)
- `int_chronic_care_outcome.sql` (if not already in Session #12)

**Key considerations**:
- `create_hiv_cohort` has parameters `_startDate`, `_endDate`, `_location`, `_birthDateDivider`
- In dbt, these become `{{ var('start_date') }}`, `{{ var('end_date') }}`, etc. or dbt macro arguments
- The `hiv_cohort` temporary table becomes a dbt model materialized as `table` or `ephemeral`

### Session #14: Reporting Procedures -> Reporting Models

**Models** (in `models/reporting/`):

*MOH Reports:*
- `rpt_moh_cohort_disaggregated.sql` + `rpt_moh_cohort_disaggregated_generic.sql`
- `rpt_moh_tx_new.sql` + `rpt_moh_tx_new_generic.sql`
- `rpt_moh_tpt_initiation.sql` + `rpt_moh_tpt_initiation_generic.sql`

*PEPFAR Reports:*
- `rpt_pepfar_cohort_disaggregated.sql` + `rpt_pepfar_cohort_disaggregated_generic.sql`
- `rpt_pepfar_tx_new.sql` + `rpt_pepfar_tx_new_generic.sql`
- `rpt_pepfar_tx_tb.sql` + `rpt_pepfar_tx_tb_generic.sql`
- `rpt_pepfar_tx_tml.sql` + `rpt_pepfar_tx_tml_generic.sql`
- `rpt_pepfar_tx_hiv_htn.sql` + `rpt_pepfar_tx_hiv_htn_generic.sql`

*Active Patient Reports:*
- `rpt_active_art.sql`
- `rpt_active_eid.sql`
- `rpt_active_ncd.sql`
- `rpt_active_pdc.sql`

*Operational Reports:*
- `rpt_ic3_data.sql`
- `rpt_mh_data.sql`
- `rpt_identifiers.sql`
- `rpt_trace_criteria.sql`
- `rpt_appt_alerts.sql`
- `rpt_priority_patients.sql`
- `rpt_patients_expected.sql`

*Survival Analysis:*
- `rpt_survival_analysis.sql`
- `rpt_survival_analysis_option_b.sql`

### `[NEW from article]` Phase 3 Quality Gates

- All intermediate and reporting dbt models compile and pass tests
- Reporting output matches existing stored procedure output for at least 3 representative date ranges
- dbt documentation graph shows correct lineage from `omrs_*` sources through intermediates to reports

---

## Phase 4 -- Consolidation + Airflow Finalization (Sessions #15-16)

**Goal**: Replace SQL Server bulk import with dbt consolidation models and finalize the Airflow DAG.

### Session #15: SQL Server Consolidation Replacement

**Current process** (`refresh-sqlserver.yml`):
- Iterates over 89 tables
- For each: drop/create in SQL Server from `upperNenoReporting` schema, bulk import from both MySQL warehouses

**New approach**: dbt `UNION ALL` models in `models/consolidated/`:
```sql
-- models/consolidated/mw_art_followup.sql
{{ config(materialized='table', schema='consolidated') }}

SELECT *, 'upper_neno' as source_warehouse
FROM {{ source('upper_neno_reporting', 'mw_art_followup') }}

UNION ALL

SELECT *, 'lower_neno' as source_warehouse
FROM {{ source('lower_neno_reporting', 'mw_art_followup') }}
```

- Create a dbt macro to generate this pattern for all 89 tables (DRY)
- `[UPDATED from article]` **Use Airflow's native SQL Server integration** (`MsSqlOperator` or `MsSqlHook`) for any SQL Server-specific operations that dbt cannot handle natively, leveraging Airflow's plug-in extensibility highlighted in the article
- `[NEW from article]` **Add data reconciliation step**: After each consolidated table load, run row-count and checksum comparisons between the dbt output and the existing SQL Server tables

### Session #16: Airflow DAG Finalization

**Final DAG structure**:
```
refresh_full_dag (scheduled daily)
  |
  +-- source_freshness_check          [NEW from article]
  |
  +-- [TaskGroup] refresh_upper_neno
  |     +-- dbt_source_freshness --upper-neno
  |     +-- dbt_run --select tag:omrs --target upper_neno
  |     +-- dbt_run --select tag:warehouse --target upper_neno
  |     +-- dbt_run --select tag:derived --target upper_neno
  |     +-- dbt_test --select tag:warehouse --target upper_neno
  |
  +-- [TaskGroup] refresh_lower_neno  (parallel with upper_neno)
  |     +-- (same structure, --target lower_neno)
  |
  +-- [TaskGroup] refresh_consolidated  (after both neno tasks)
  |     +-- dbt_run --select tag:consolidated
  |     +-- dbt_test --select tag:consolidated
  |     +-- data_reconciliation_check  [NEW from article]
  |
  +-- [TaskGroup] refresh_reporting  (after consolidated)
  |     +-- dbt_run --select tag:intermediate
  |     +-- dbt_run --select tag:reporting
  |     +-- dbt_test --select tag:reporting
  |
  +-- notification_task               [NEW from article]
```

**`[UPDATED from article]` Airflow DAG Features**:
- **Retries**: All dbt tasks get `retries=3, retry_delay=timedelta(minutes=5)`
- **Alerting**: `on_failure_callback` sends Slack/email notifications
- **SLA monitoring**: Critical reporting tasks have SLA definitions
- **Task dependencies**: Explicit `>>` operator chains matching the `refresh-full.yml` serial pipeline
- **dbt source freshness**: Pre-flight check before each warehouse load to verify OpenMRS data is current

**`[NEW from article]` Parameterization**:
- Airflow Variables for: `start_date`, `end_date`, `location`, `birth_date_divider`
- dbt vars populated from Airflow context: `{{ var('key_prefix') }}`, `{{ var('pih_country') }}`
- Jinja templating in DAG for dynamic datasource selection (replacing PETL's `${datasource}` pattern)

**`[NEW from article]` Monitoring Dashboard**:
- Create Airflow dashboard with key metrics:
  - DAG run duration trends
  - Task failure rates
  - Source freshness status
  - Row count trends per warehouse table

---

## `[NEW from article]` Phase 4.5 -- Data Governance + Documentation (Session #16.5)

**Goal**: Leverage dbt's built-in governance features that the article identifies as a key upgrade over Pentaho.

### Tasks

1. **Complete `schema.yml` documentation** for all models:
   - Business descriptions for every model and column
   - Ownership metadata (`meta: {owner: 'data-team'}`)
   - Tags for domain classification

2. **dbt test suite completion**:
   - Generic tests: `unique`, `not_null`, `accepted_values`, `relationships` on all models
   - Custom singular tests for business rules (e.g., "all patients in `rpt_active_art` must have state = 'On antiretrovirals'")
   - Source freshness tests on all `omrs_*` sources

3. **Data lineage review**:
   - Generate `dbt docs` and review lineage graph
   - Verify all models are properly connected via `ref()` and `source()`
   - Identify any orphaned models or circular dependencies

4. **Exposure definitions**:
   - Define dbt exposures for downstream consumers (MOH reports, PEPFAR reports, clinical dashboards)

---

## Phase 5 -- Validation + Cutover (Sessions #17-18)

**Goal**: Validate the new pipeline against the old one and cut over to production.

### Session #17: Parallel Run Comparison

**`[UPDATED from article]` Comprehensive Validation Strategy**:

1. **Row count comparison**: For all 89 warehouse tables, compare row counts between Pentaho-loaded and dbt-loaded tables. Tolerance: exact match (0% variance).

2. **Column-level checksums**: For critical tables (`mw_patient`, `mw_art_followup`, `mw_eid_followup`, `mw_ncd_visits`), compute MD5 checksums on key columns and compare.

3. **Reporting output comparison**: Run all 50 stored procedures / dbt reporting models with identical date parameters and compare:
   - Total row counts
   - Aggregate values (sums, counts, averages)
   - Sample row-level comparison (first 100 rows sorted by patient_id)

4. **Edge case testing**:
   - Patients with no encounters
   - Patients enrolled in multiple programs simultaneously
   - Date boundary conditions (patients with visits exactly on `_startDate` or `_endDate`)
   - NULL handling in join columns (`patient_id`, `visit_date`, `location`)

5. **`[NEW from article]` Performance benchmarking**:
   - Compare end-to-end DAG execution time vs. PETL pipeline execution time
   - Identify any dbt models that take significantly longer than their Pentaho counterparts
   - Optimize slow models (incremental materialization, indexing, query restructuring)

6. **`[NEW from article]` Regression test suite**:
   - Create a persistent set of SQL-based comparison queries that can be re-run on any future dbt changes
   - Store expected outputs as dbt seeds for automated comparison

### Session #18: Cutover and Decommission

1. **Pre-cutover checklist**:
   - [ ] All 89 warehouse tables match between old and new pipelines
   - [ ] All 50+ reporting outputs match
   - [ ] Airflow DAG has run successfully for 3+ consecutive days in parallel
   - [ ] Alerting and monitoring are configured and tested
   - [ ] Rollback plan documented and tested
   - [ ] Stakeholders (MOH, PEPFAR, clinical staff) notified of maintenance window

2. **`[NEW from article]` Rollback plan**:
   - Keep PETL + Pentaho pipeline intact and runnable for 30 days post-cutover
   - Document exact steps to revert to old pipeline if issues arise
   - Maintain database snapshots from the last successful old-pipeline run

3. **Cutover steps**:
   - Disable PETL scheduled execution
   - Run final dbt pipeline and verify outputs
   - Enable Airflow DAG scheduling
   - Verify first automated Airflow run completes successfully
   - Monitor for 48 hours before declaring success

4. **Decommission steps** (after 30-day stabilization):
   - Archive Pentaho `.ktr` and `.kjb` files (keep in git history)
   - Remove PETL configuration from servers
   - Archive `~/.kettle/` configuration
   - Update documentation to reflect new architecture
   - Remove Pentaho dependencies from `pom.xml` and Maven build

---

## `[NEW from article]` Pentaho-Specific Migration Gotchas for `apzu-etl`

These are risks and pitfalls specific to this codebase that the article's recommendations help mitigate:

### 1. MergeJoin Ordering Sensitivity
Pentaho's `MergeJoin` step requires both input streams to be sorted by the join key. If the `TableInput` SQL doesn't include an `ORDER BY`, Pentaho may produce non-deterministic results that have been "working" by accident. When converting to dbt CTEs with `LEFT JOIN`, verify that the Pentaho output was actually correct, not just coincidentally ordered.

### 2. MySQL Session Variable Fragility (`@r`/`@u` pattern)
Found in all 16 `create_last_*_outcome*` procedures. This pattern is:
- Non-standard SQL (MySQL-specific)
- Execution-order dependent (not guaranteed in MySQL 8+)
- Difficult to test in isolation

The migration to `ROW_NUMBER() OVER(...)` is a correctness improvement, not just a style change.

### 3. Temporary Table Chain in Procedures
Procedures like `create_hiv_cohort` create temporary tables and then call other procedures (`create_last_art_outcome_at_facility`) that also create temporary tables. In dbt, this chain becomes a `ref()` dependency graph, which is more explicit and testable.

### 4. key_prefix Parameter for Multi-Site Data
The `key_prefix` (10 for Upper Neno, 20 for Lower Neno) is appended to primary keys during import. In dbt, this should be a `var()` or macro parameter, and the consolidation layer should use it for deduplication.

### 5. Schema Recreation on Every Run
The current pipeline drops and recreates ALL tables on every run (`create-schema.kjb`). In dbt, `materialized='table'` does this by default for table materializations, but consider `materialized='incremental'` for large tables to improve performance.

### 6. Derived Table SQL Execution
The `mw_art_regimen_changes` table is created via `sql-execution` job type (not Pentaho). This maps directly to a dbt model with a SQL `SELECT` statement -- the simplest conversion in the entire pipeline.

### 7. SQL Server Bulk Import Specifics
The `sqlserver-bulk-import` job type uses optimized bulk loading. The dbt `UNION ALL` approach may be slower. Consider:
- Using `dbt-sqlserver` adapter for direct SQL Server materialization
- Or keeping a thin Airflow task for bulk import using `MsSqlHook` with `bulk_insert`

### 8. Shared Connections XML
Pentaho uses `shared-connections.xml` for database connection pooling. In dbt, connections are managed via `profiles.yml`. In Airflow, connections are managed via the Airflow UI or `connections` API. Ensure connection pool sizes are adequate for parallel dbt model execution.

---

## Risk Register

| Risk | Likelihood | Impact | Mitigation |
|------|-----------|--------|------------|
| MySQL version incompatible with `ROW_NUMBER()` | Medium | High | Verify MySQL 8.0+ on all targets; provide MySQL 5.7 fallback macros |
| dbt execution slower than Pentaho for large tables | Medium | Medium | Profile early in Phase 2; use incremental materializations |
| SQL Server bulk import performance regression | High | Medium | Benchmark in Session #15; keep bulk import option via Airflow |
| Reporting output discrepancies | Medium | High | Comprehensive Phase 5 validation; 30-day parallel run |
| Airflow scheduler reliability | Low | High | Use managed Airflow (MWAA); configure alerting and retries |
| `[NEW from article]` Loss of Pentaho visual debugging | Medium | Low | dbt's `dbt debug`, `dbt compile --select`, and lineage graph replace Spoon |
| `[NEW from article]` Team skill gap (Pentaho -> dbt/Airflow) | Medium | Medium | Provide training in Phase 1; document all conversion patterns in playbook |
| `[NEW from article]` Data quality regression during migration | Medium | High | dbt tests + Phase 2 quality gates + Phase 5 parallel comparison |

---

## Session Summary

| Session | Phase | Description | Parallelizable |
|---------|-------|-------------|----------------|
| #1 | 0 | Build Playbook + Inventory | No (foundation) |
| #2 | 1 | dbt Project Init + Sources | No (depends on #1) |
| #3 | 1 | POC Transform Conversion | No (depends on #2) |
| #4 | 1 | Airflow DAG Skeleton | Yes (parallel with #3) |
| #5 | 2 | HIV/ART Transforms (14) | Yes |
| #6 | 2 | EID + Lab Tests (7) | Yes |
| #7 | 2 | NCD Transforms (12) | Yes |
| #8 | 2 | Nutrition Transforms (8) | Yes |
| #9 | 2 | PDC + Sickle Cell + TB (18) | Yes |
| #10 | 2 | POC + TB + MH + Utilities (16+) | Yes |
| #11 | 3 | Foundation Procs + Functions -> Seeds/Macros | No (depends on Phase 2) |
| #12 | 3 | Outcome Procs -> Intermediate Models | No (depends on #11) |
| #13 | 3 | Cohort Procs -> Intermediate Models | No (depends on #12) |
| #14 | 3 | Reporting Procs -> Reporting Models | No (depends on #13) |
| #15 | 4 | SQL Server Consolidation Replacement | No (depends on Phase 3) |
| #16 | 4 | Airflow DAG Finalization | No (depends on #15) |
| #16.5 | 4.5 | Data Governance + Documentation `[NEW]` | Yes (parallel with #16) |
| #17 | 5 | Parallel Run Comparison | No (depends on Phase 4) |
| #18 | 5 | Cutover and Decommission | No (depends on #17) |

**Total sessions**: 19 (up from original 18, added Session #16.5 for data governance)

---

## Appendix: File Counts by Domain

| Domain | `.ktr` Transforms | Table DDLs | Procedures | Functions |
|--------|-------------------|------------|------------|-----------|
| HIV/ART | 14 | 12 | 8 | 2 |
| EID | 6 | 5 | 3 | 1 |
| NCD (DM/HTN/Asthma/CHF/CKD/Epilepsy) | 12 | 12 | 3 | 4 |
| Mental Health | 2 | 2 | 3 | 1 |
| Nutrition | 8 | 8 | 0 | 0 |
| PDC | 13 | 12 | 1 | 0 |
| Sickle Cell | 5 | 5 | 0 | 0 |
| TB | 4 | 4 | 3 | 0 |
| POC | 10 | 10 | 0 | 0 |
| Utilities/Other | 6 | 7 | 10 | 3 |
| Reporting | 0 | 0 | 16 | 0 |
| **Total** | **85** | **82** | **50** | **11** |
