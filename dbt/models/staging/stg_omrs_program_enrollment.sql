-- Staging model for OpenMRS program enrollment data
-- Replaces: jobs/pentaho/openmrs/transforms/import-into-omrs-program-enrollment.ktr

{{ config(
    materialized='view',
    tags=['staging', 'openmrs']
) }}

WITH source_enrollments AS (
    SELECT
        pp.patient_program_id,
        pp.patient_id,
        pp.program_id,
        pp.date_enrolled,
        pp.date_completed,
        pp.location_id,
        pp.uuid as enrollment_uuid
    FROM {{ source('openmrs', 'patient_program') }} pp
    WHERE pp.voided = 0
),

programs AS (
    SELECT
        program_id,
        name as program_name
    FROM {{ source('openmrs', 'program') }}
    WHERE retired = 0
),

locations AS (
    SELECT
        location_id,
        name as location_name
    FROM {{ source('openmrs', 'location') }}
    WHERE retired = 0
)

SELECT
    {{ var('key_prefix') }} * 100000000 + se.patient_program_id as patient_program_id,
    {{ var('key_prefix') }} * 100000000 + se.patient_id as patient_id,
    se.patient_program_id as source_patient_program_id,
    se.patient_id as source_patient_id,
    p.program_name as program,
    se.program_id,
    se.date_enrolled,
    se.date_completed,
    l.location_name as location,
    se.location_id,
    se.enrollment_uuid
FROM source_enrollments se
LEFT JOIN programs p ON se.program_id = p.program_id
LEFT JOIN locations l ON se.location_id = l.location_id
