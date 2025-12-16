{{
    config(
        materialized='table',
        tags=['marts', 'eid', 'register']
    )
}}

/*
    Mart model for mw_eid_register table.
    This replaces the Pentaho transformation import-into-mw-eid-register.ktr
    
    Pattern: Register-Visit-Detail Pattern
    - Enrollment data for Early Infant Diagnosis (EID) program
    - Tracks HIV-exposed children per WHO guidelines
    
    Source: stg_openmrs__encounters, stg_openmrs__observations
    Target: mw_eid_register warehouse table
*/

with encounters as (
    select * from {{ ref('stg_openmrs__encounters') }}
    where encounter_type = 'EID_INITIAL'
),

observations as (
    select * from {{ ref('stg_openmrs__observations') }}
),

enrollment_data as (
    select
        e.patient_id,
        e.visit_date as enrollment_date,
        e.location,
        max(case when o.concept = 'HCC number' then o.value_text end) as hcc_number,
        max(case when o.concept = 'Mother HIV status' then o.value_coded end) as mother_hiv_status,
        max(case when o.concept = 'Mother ART status' then o.value_coded end) as mother_art_status,
        max(case when o.concept = 'Infant feeding method' then o.value_coded end) as infant_feeding_method,
        max(case when o.concept = 'NVP at birth' then o.value_coded end) as nvp_at_birth,
        max(case when o.concept = 'Birth weight' then o.value_numeric end) as birth_weight
    from encounters e
    left join observations o on e.encounter_id = o.encounter_id
    group by e.patient_id, e.visit_date, e.location
),

final as (
    select
        row_number() over (order by patient_id, enrollment_date) as eid_register_id,
        patient_id,
        hcc_number,
        enrollment_date,
        location,
        mother_hiv_status,
        mother_art_status,
        infant_feeding_method,
        nvp_at_birth,
        birth_weight
    from enrollment_data
)

select * from final
