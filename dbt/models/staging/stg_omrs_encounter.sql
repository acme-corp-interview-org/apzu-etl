{{
    config(
        materialized='view',
        tags=['staging', 'openmrs']
    )
}}

with source as (
    select * from {{ source('openmrs', 'omrs_encounter') }}
),

staged as (
    select
        encounter_id,
        patient_id,
        encounter_type,
        encounter_datetime,
        date(encounter_datetime) as visit_date,
        location,
        uuid as encounter_uuid
    from source
)

select * from staged
