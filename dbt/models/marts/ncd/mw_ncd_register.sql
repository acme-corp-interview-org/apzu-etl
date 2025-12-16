{{
    config(
        materialized='table',
        tags=['marts', 'ncd', 'register']
    )
}}

/*
    Mart model for mw_ncd_register table.
    This replaces the Pentaho transformation import-into-mw-ncd-register.ktr
    
    Pattern: Register-Visit-Detail Pattern
    - Enrollment data for Non-Communicable Disease (NCD) program
    - Supports diabetes, hypertension, asthma, epilepsy, mental health, CKD, CHF
    
    Source: stg_openmrs__encounters, stg_openmrs__observations
    Target: mw_ncd_register warehouse table
*/

with encounters as (
    select * from {{ ref('stg_openmrs__encounters') }}
    where encounter_type in (
        'NCD_INITIAL',
        'DIABETES_HYPERTENSION_INITIAL',
        'ASTHMA_INITIAL',
        'EPILEPSY_INITIAL',
        'MENTAL_HEALTH_INITIAL',
        'CKD_INITIAL',
        'CHF_INITIAL'
    )
),

observations as (
    select * from {{ ref('stg_openmrs__observations') }}
),

enrollment_data as (
    select
        e.patient_id,
        e.visit_date as enrollment_date,
        e.location,
        e.encounter_type as program_type,
        max(case when o.concept = 'NCD number' then o.value_text end) as ncd_number,
        max(case when o.concept = 'Diagnosis' then o.value_coded end) as diagnosis,
        max(case when o.concept = 'Date of diagnosis' then o.value_datetime end) as diagnosis_date,
        max(case when o.concept = 'Height (cm)' then o.value_numeric end) as height,
        max(case when o.concept = 'Weight (kg)' then o.value_numeric end) as weight,
        max(case when o.concept = 'Systolic blood pressure' then o.value_numeric end) as systolic_bp,
        max(case when o.concept = 'Diastolic blood pressure' then o.value_numeric end) as diastolic_bp
    from encounters e
    left join observations o on e.encounter_id = o.encounter_id
    group by e.patient_id, e.visit_date, e.location, e.encounter_type
),

final as (
    select
        row_number() over (order by patient_id, enrollment_date) as ncd_register_id,
        patient_id,
        ncd_number,
        enrollment_date,
        location,
        program_type,
        diagnosis,
        diagnosis_date,
        height,
        weight,
        systolic_bp,
        diastolic_bp
    from enrollment_data
)

select * from final
