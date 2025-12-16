{{
    config(
        materialized='view',
        tags=['staging', 'openmrs', 'patient']
    )
}}

/*
    Staging model for OpenMRS patients.
    This replaces the patient extraction logic from import-into-mw-patient.ktr
    
    Source: omrs_patient
    Target: Staging layer for patient data
*/

with source as (
    select * from {{ source('openmrs', 'omrs_patient') }}
),

patient_identifiers as (
    select
        patient_id,
        identifier,
        type,
        location
    from {{ source('openmrs', 'omrs_patient_identifier') }}
),

relationships as (
    select
        patient_id,
        related_person as chw
    from {{ source('openmrs', 'omrs_relationship') }}
    where relationship_type = 'Community Health Worker'
),

staged as (
    select
        {{ var('key_prefix') }} * 1000000 + s.patient_id as patient_id,
        pi.identifier,
        s.first_name,
        s.last_name,
        s.gender,
        s.birthdate,
        s.birthdate_estimated,
        s.phone_number,
        s.district,
        s.traditional_authority,
        s.village,
        r.chw,
        s.dead,
        s.death_date,
        s.patient_uuid
    from source s
    left join patient_identifiers pi 
        on s.patient_id = pi.patient_id 
        and pi.type = 'ARV Number'
    left join relationships r 
        on s.patient_id = r.patient_id
)

select * from staged
