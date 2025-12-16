{{
    config(
        materialized='table',
        tags=['marts', 'core', 'patient']
    )
}}

/*
    Mart model for mw_patient table.
    This replaces the Pentaho transformation import-into-mw-patient.ktr
    
    Pattern: Merge Join Pattern
    - Base patient data from omrs_patient
    - LEFT OUTER JOIN with CHW relationship data
    - LEFT OUTER JOIN with patient identifiers
    
    Source: stg_openmrs__patients
    Target: mw_patient warehouse table
*/

with patients as (
    select * from {{ ref('stg_openmrs__patients') }}
),

final as (
    select
        patient_id,
        identifier,
        first_name,
        last_name,
        gender,
        birthdate,
        birthdate_estimated,
        phone_number,
        district,
        traditional_authority,
        village,
        chw,
        dead,
        death_date,
        patient_uuid
    from patients
)

select * from final
