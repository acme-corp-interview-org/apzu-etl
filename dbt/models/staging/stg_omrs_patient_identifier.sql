-- Staging model for OpenMRS patient identifier data
-- Replaces: jobs/pentaho/openmrs/transforms/import-into-omrs-patient-identifier.ktr

{{ config(
    materialized='view',
    tags=['staging', 'openmrs']
) }}

WITH source_identifiers AS (
    SELECT
        pi.patient_identifier_id,
        pi.patient_id,
        pi.identifier,
        pi.identifier_type,
        pi.location_id,
        pi.preferred,
        pi.uuid as identifier_uuid
    FROM {{ source('openmrs', 'patient_identifier') }} pi
    WHERE pi.voided = 0
),

identifier_types AS (
    SELECT
        patient_identifier_type_id,
        name as identifier_type_name
    FROM {{ source('openmrs', 'patient_identifier_type') }}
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
    {{ var('key_prefix') }} * 100000000 + si.patient_identifier_id as patient_identifier_id,
    {{ var('key_prefix') }} * 100000000 + si.patient_id as patient_id,
    si.patient_identifier_id as source_patient_identifier_id,
    si.patient_id as source_patient_id,
    si.identifier,
    it.identifier_type_name as type,
    l.location_name as location,
    si.location_id,
    si.preferred,
    si.identifier_uuid
FROM source_identifiers si
LEFT JOIN identifier_types it ON si.identifier_type = it.patient_identifier_type_id
LEFT JOIN locations l ON si.location_id = l.location_id
