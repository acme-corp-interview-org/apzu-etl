{{
    config(
        materialized='view',
        tags=['staging', 'openmrs']
    )
}}

with source as (
    select * from {{ source('openmrs', 'omrs_patient') }}
),

staged as (
    select
        patient_id,
        gender,
        birthdate,
        birthdate_estimated,
        dead,
        death_date,
        uuid as patient_uuid
    from source
)

select * from staged
