-- Staging model for OpenMRS encounter data
-- Replaces: jobs/pentaho/openmrs/transforms/import-into-omrs-encounter.ktr

{{ config(
    materialized='view',
    tags=['staging', 'openmrs']
) }}

WITH source_encounters AS (
    SELECT
        e.encounter_id,
        e.patient_id,
        e.encounter_type,
        e.encounter_datetime,
        e.date_created,
        e.location_id,
        e.visit_id,
        e.uuid as encounter_uuid
    FROM {{ source('openmrs', 'encounter') }} e
    WHERE e.voided = 0
),

encounter_types AS (
    SELECT
        encounter_type_id,
        name as encounter_type_name
    FROM {{ source('openmrs', 'encounter_type') }}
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
    {{ var('key_prefix') }} * 100000000 + se.encounter_id as encounter_id,
    {{ var('key_prefix') }} * 100000000 + se.patient_id as patient_id,
    se.encounter_id as source_encounter_id,
    se.patient_id as source_patient_id,
    et.encounter_type_name as encounter_type,
    DATE(se.encounter_datetime) as visit_date,
    se.encounter_datetime,
    se.date_created,
    l.location_name as location,
    se.location_id,
    se.visit_id,
    se.encounter_uuid
FROM source_encounters se
LEFT JOIN encounter_types et ON se.encounter_type = et.encounter_type_id
LEFT JOIN locations l ON se.location_id = l.location_id
