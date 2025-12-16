-- Mart model for patient demographics
-- Replaces: jobs/pentaho/malawi/transforms/import-into-mw-patient.ktr
-- Target table: mw_patient

{{ config(
    materialized='table',
    tags=['marts', 'patient']
) }}

WITH patients AS (
    SELECT
        patient_id,
        source_patient_id,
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
    FROM {{ ref('stg_omrs_patient') }}
),

-- Get the primary identifier (ARV Number preferred)
primary_identifiers AS (
    SELECT
        patient_id,
        identifier,
        ROW_NUMBER() OVER (
            PARTITION BY patient_id 
            ORDER BY 
                CASE type 
                    WHEN 'ARV Number' THEN 1 
                    WHEN 'HCC Number' THEN 2 
                    ELSE 3 
                END,
                preferred DESC
        ) as rn
    FROM {{ ref('stg_omrs_patient_identifier') }}
)

SELECT
    p.patient_id,
    pi.identifier,
    p.first_name,
    p.last_name,
    p.gender,
    p.birthdate,
    p.birthdate_estimated,
    p.phone_number,
    p.district,
    p.traditional_authority,
    p.village,
    p.chw,
    p.dead,
    p.death_date,
    p.patient_uuid
FROM patients p
LEFT JOIN primary_identifiers pi 
    ON p.patient_id = pi.patient_id 
    AND pi.rn = 1
