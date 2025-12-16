{{
    config(
        materialized='table',
        tags=['marts', 'art', 'register']
    )
}}

/*
    Mart model for mw_art_register table.
    This replaces the Pentaho transformation import-into-mw-art-register.ktr
    
    Pattern: Register-Visit-Detail Pattern
    - Enrollment data for ART program
    - Tracks patient registration and initial enrollment details
    
    Source: stg_openmrs__encounters, stg_openmrs__observations
    Target: mw_art_register warehouse table
*/

with encounters as (
    select * from {{ ref('stg_openmrs__encounters') }}
    where encounter_type = 'ART_INITIAL'
),

observations as (
    select * from {{ ref('stg_openmrs__observations') }}
),

art_number as (
    select
        patient_id,
        identifier as art_number,
        location
    from {{ source('openmrs', 'omrs_patient_identifier') }}
    where type = 'ARV Number'
),

enrollment_data as (
    select
        e.patient_id,
        e.visit_date as enrollment_date,
        e.location,
        max(case when o.concept = 'Date of HIV diagnosis' then o.value_datetime end) as hiv_diagnosis_date,
        max(case when o.concept = 'Date antiretrovirals started' then o.value_datetime end) as art_start_date,
        max(case when o.concept = 'Reason for starting ARVs' then o.value_coded end) as reason_for_starting_arvs,
        max(case when o.concept = 'WHO clinical stage' then o.value_coded end) as who_stage_at_enrollment,
        max(case when o.concept = 'CD4 count' then o.value_numeric end) as cd4_at_enrollment,
        max(case when o.concept = 'Height (cm)' then o.value_numeric end) as height_at_enrollment,
        max(case when o.concept = 'Weight (kg)' then o.value_numeric end) as weight_at_enrollment,
        max(case when o.concept = 'Transfer in' then o.value_coded end) as transfer_in,
        max(case when o.concept = 'Transfer in date' then o.value_datetime end) as transfer_in_date
    from encounters e
    left join observations o on e.encounter_id = o.encounter_id
    group by e.patient_id, e.visit_date, e.location
),

final as (
    select
        row_number() over (order by ed.patient_id, ed.enrollment_date) as art_register_id,
        ed.patient_id,
        an.art_number,
        ed.enrollment_date,
        ed.location,
        ed.hiv_diagnosis_date,
        ed.art_start_date,
        ed.reason_for_starting_arvs,
        ed.who_stage_at_enrollment,
        ed.cd4_at_enrollment,
        ed.height_at_enrollment,
        ed.weight_at_enrollment,
        ed.transfer_in,
        ed.transfer_in_date
    from enrollment_data ed
    left join art_number an on ed.patient_id = an.patient_id and ed.location = an.location
)

select * from final
