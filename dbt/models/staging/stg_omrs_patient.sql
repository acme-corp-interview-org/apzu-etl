-- Staging model for OpenMRS patient data
-- Replaces: jobs/pentaho/openmrs/transforms/import-into-omrs-patient.ktr

{{ config(
    materialized='view',
    tags=['staging', 'openmrs']
) }}

WITH source_patients AS (
    SELECT
        p.patient_id,
        p.voided,
        per.gender,
        per.birthdate,
        per.birthdate_estimated,
        per.dead,
        per.death_date,
        per.uuid as patient_uuid
    FROM {{ source('openmrs', 'patient') }} p
    INNER JOIN {{ source('openmrs', 'person') }} per ON p.patient_id = per.person_id
    WHERE p.voided = 0
      AND per.voided = 0
),

patient_names AS (
    SELECT
        person_id,
        given_name as first_name,
        family_name as last_name
    FROM {{ source('openmrs', 'person_name') }}
    WHERE voided = 0
      AND preferred = 1
),

patient_addresses AS (
    SELECT
        person_id,
        state_province as district,
        county_district as traditional_authority,
        city_village as village
    FROM {{ source('openmrs', 'person_address') }}
    WHERE voided = 0
      AND preferred = 1
),

patient_phone AS (
    SELECT
        person_id,
        value as phone_number
    FROM {{ source('openmrs', 'person_attribute') }}
    WHERE voided = 0
      AND person_attribute_type_id = (
          SELECT person_attribute_type_id 
          FROM {{ source('openmrs', 'person_attribute_type') }}
          WHERE name = 'Telephone Number'
      )
),

patient_chw AS (
    SELECT
        person_id,
        value as chw
    FROM {{ source('openmrs', 'person_attribute') }}
    WHERE voided = 0
      AND person_attribute_type_id = (
          SELECT person_attribute_type_id 
          FROM {{ source('openmrs', 'person_attribute_type') }}
          WHERE name = 'Health Surveillance Assistant'
      )
)

SELECT
    {{ var('key_prefix') }} * 100000000 + sp.patient_id as patient_id,
    sp.patient_id as source_patient_id,
    pn.first_name,
    pn.last_name,
    sp.gender,
    sp.birthdate,
    sp.birthdate_estimated,
    pp.phone_number,
    pa.district,
    pa.traditional_authority,
    pa.village,
    pc.chw,
    sp.dead,
    sp.death_date,
    sp.patient_uuid
FROM source_patients sp
LEFT JOIN patient_names pn ON sp.patient_id = pn.person_id
LEFT JOIN patient_addresses pa ON sp.patient_id = pa.person_id
LEFT JOIN patient_phone pp ON sp.patient_id = pp.person_id
LEFT JOIN patient_chw pc ON sp.patient_id = pc.person_id
