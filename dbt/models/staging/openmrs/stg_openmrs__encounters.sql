{{
    config(
        materialized='view',
        tags=['staging', 'openmrs', 'encounter']
    )
}}

/*
    Staging model for OpenMRS encounters.
    This provides the base encounter data for all clinical domain transformations.
    
    Source: omrs_encounter
    Target: Staging layer for encounter data
*/

with source as (
    select * from {{ source('openmrs', 'omrs_encounter') }}
),

staged as (
    select
        {{ var('key_prefix') }} * 1000000 + encounter_id as encounter_id,
        {{ var('key_prefix') }} * 1000000 + patient_id as patient_id,
        encounter_type,
        encounter_datetime,
        date(encounter_datetime) as visit_date,
        location,
        form,
        voided
    from source
    where voided = 0 or voided is null
)

select * from staged
