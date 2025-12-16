-- Mart model for ART register (program enrollment)
-- Replaces: jobs/pentaho/malawi/transforms/import-into-mw-art-register.ktr
-- Target table: mw_art_register

{{ config(
    materialized='table',
    tags=['marts', 'art']
) }}

WITH art_enrollments AS (
    SELECT
        patient_program_id,
        patient_id,
        program,
        date_enrolled,
        date_completed,
        location
    FROM {{ ref('stg_omrs_program_enrollment') }}
    WHERE program = 'HIV Program'
),

-- Get ARV Number identifier
arv_identifiers AS (
    SELECT
        patient_id,
        identifier as arv_number,
        location
    FROM {{ ref('stg_omrs_patient_identifier') }}
    WHERE type = 'ARV Number'
),

-- Get HCC Number identifier
hcc_identifiers AS (
    SELECT
        patient_id,
        identifier as hcc_number,
        location
    FROM {{ ref('stg_omrs_patient_identifier') }}
    WHERE type = 'HCC Number'
),

-- Get patient demographics
patients AS (
    SELECT
        patient_id,
        first_name,
        last_name,
        gender,
        birthdate,
        village
    FROM {{ ref('mw_patient') }}
)

SELECT
    ae.patient_program_id as art_register_id,
    ae.patient_id,
    arv.arv_number,
    hcc.hcc_number,
    p.first_name,
    p.last_name,
    p.gender,
    p.birthdate,
    p.village,
    ae.date_enrolled as art_start_date,
    ae.date_completed as art_end_date,
    ae.location
FROM art_enrollments ae
LEFT JOIN arv_identifiers arv ON ae.patient_id = arv.patient_id AND ae.location = arv.location
LEFT JOIN hcc_identifiers hcc ON ae.patient_id = hcc.patient_id AND ae.location = hcc.location
LEFT JOIN patients p ON ae.patient_id = p.patient_id
