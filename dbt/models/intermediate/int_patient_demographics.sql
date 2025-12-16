{{
    config(
        materialized='table',
        tags=['intermediate', 'patient']
    )
}}

with patients as (
    select * from {{ ref('stg_omrs_patient') }}
),

identifiers as (
    select * from {{ ref('stg_omrs_patient_identifier') }}
),

arv_identifiers as (
    select
        patient_id,
        identifier as arv_number,
        location
    from identifiers
    where identifier_type = 'ARV Number'
),

hcc_identifiers as (
    select
        patient_id,
        identifier as hcc_number,
        location
    from identifiers
    where identifier_type = 'HCC Number'
),

relationships as (
    select
        r.patient_id,
        r.related_person as chw
    from {{ source('openmrs', 'omrs_relationship') }} r
    where r.relationship_type = 'Community Health Worker'
),

patient_addresses as (
    select
        patient_id,
        district,
        traditional_authority,
        village
    from {{ source('openmrs', 'omrs_patient') }}
),

final as (
    select
        p.patient_id,
        coalesce(arv.arv_number, hcc.hcc_number) as identifier,
        p.gender,
        p.birthdate,
        p.birthdate_estimated,
        pa.district,
        pa.traditional_authority,
        pa.village,
        rel.chw,
        p.dead,
        p.death_date,
        p.patient_uuid
    from patients p
    left join arv_identifiers arv on p.patient_id = arv.patient_id
    left join hcc_identifiers hcc on p.patient_id = hcc.patient_id
    left join patient_addresses pa on p.patient_id = pa.patient_id
    left join relationships rel on p.patient_id = rel.patient_id
)

select * from final
