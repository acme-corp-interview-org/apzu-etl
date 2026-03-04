-- Final program state table with lookup enrichment
-- Replicates the Kettle import-into-omrs-program-state.ktr transformation
with states as (
    select * from {{ ref('stg_openmrs__program_state') }}
),

concept_lookup as (
    select * from {{ ref('lookup_concept') }}
),

location_lookup as (
    select * from {{ ref('lookup_location') }}
)

select
    s.program_state_id,
    s.uuid,
    s.program_enrollment_id,
    s.patient_id,
    pc.target_value as program,
    wc.target_value as workflow,
    sc.target_value as state,
    s.start_date,
    s.age_years_at_start,
    s.age_months_at_start,
    s.end_date,
    s.age_years_at_end,
    s.age_months_at_end,
    loc.target_value as location
from states s
left join concept_lookup pc on s.program_concept_id = pc.source_key
left join concept_lookup wc on s.workflow_concept_id = wc.source_key
left join concept_lookup sc on s.state_concept_id = sc.source_key
left join location_lookup loc on s.location_id = loc.source_key
