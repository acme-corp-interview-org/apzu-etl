{{
    config(
        materialized='view',
        tags=['staging', 'openmrs', 'observation']
    )
}}

/*
    Staging model for OpenMRS observations.
    This provides the base observation data for all clinical domain transformations.
    The EAV (Entity-Attribute-Value) model is denormalized in downstream models.
    
    Source: omrs_obs
    Target: Staging layer for observation data
*/

with source as (
    select * from {{ source('openmrs', 'omrs_obs') }}
),

staged as (
    select
        {{ var('key_prefix') }} * 1000000 + obs_id as obs_id,
        {{ var('key_prefix') }} * 1000000 + person_id as patient_id,
        {{ var('key_prefix') }} * 1000000 + encounter_id as encounter_id,
        concept,
        value_coded,
        value_numeric,
        value_text,
        value_datetime,
        obs_datetime,
        date(obs_datetime) as obs_date,
        location,
        voided
    from source
    where voided = 0 or voided is null
)

select * from staged
