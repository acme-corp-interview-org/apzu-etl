-- Final program enrollment table with lookup enrichment
-- Replicates the Kettle import-into-omrs-program-enrollment.ktr transformation
with enrollments as (
    select * from {{ ref('stg_openmrs__program_enrollment') }}
),

concept_lookup as (
    select * from {{ ref('lookup_concept') }}
),

location_lookup as (
    select * from {{ ref('lookup_location') }}
)

select
    e.program_enrollment_id,
    e.uuid,
    e.patient_id,
    pc.target_value as program,
    e.enrollment_date,
    e.age_years_at_enrollment,
    e.age_months_at_enrollment,
    loc.target_value as location,
    e.completion_date,
    e.age_years_at_completion,
    e.age_months_at_completion,
    oc.target_value as outcome
from enrollments e
left join concept_lookup pc on e.program_concept_id = pc.source_key
left join concept_lookup oc on e.outcome_concept_id = oc.source_key
left join location_lookup loc on e.location_id = loc.source_key
