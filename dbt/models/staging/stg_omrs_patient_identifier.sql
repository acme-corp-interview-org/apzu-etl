{{
    config(
        materialized='view',
        tags=['staging', 'openmrs']
    )
}}

with source as (
    select * from {{ source('openmrs', 'omrs_patient_identifier') }}
),

staged as (
    select
        patient_id,
        identifier,
        type as identifier_type,
        location,
        preferred
    from source
)

select * from staged
