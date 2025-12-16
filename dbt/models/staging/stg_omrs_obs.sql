{{
    config(
        materialized='view',
        tags=['staging', 'openmrs']
    )
}}

with source as (
    select * from {{ source('openmrs', 'omrs_obs') }}
),

staged as (
    select
        obs_id,
        person_id as patient_id,
        encounter_id,
        concept,
        value_coded,
        value_numeric,
        value_text,
        value_datetime,
        obs_datetime,
        date(obs_datetime) as obs_date,
        location,
        uuid as obs_uuid
    from source
)

select * from staged
