-- Staging model for OpenMRS observation data
-- Replaces: jobs/pentaho/openmrs/transforms/import-into-omrs-obs.ktr

{{ config(
    materialized='view',
    tags=['staging', 'openmrs']
) }}

WITH source_obs AS (
    SELECT
        o.obs_id,
        o.person_id as patient_id,
        o.encounter_id,
        o.concept_id,
        o.obs_datetime,
        o.obs_group_id,
        o.value_coded,
        o.value_numeric,
        o.value_datetime,
        o.value_text,
        o.value_drug,
        o.comments,
        o.uuid as obs_uuid
    FROM {{ source('openmrs', 'obs') }} o
    WHERE o.voided = 0
),

concepts AS (
    SELECT
        c.concept_id,
        cn.name as concept_name
    FROM {{ source('openmrs', 'concept') }} c
    INNER JOIN {{ source('openmrs', 'concept_name') }} cn 
        ON c.concept_id = cn.concept_id
    WHERE c.retired = 0
      AND cn.voided = 0
      AND cn.locale = 'en'
      AND cn.concept_name_type = 'FULLY_SPECIFIED'
),

coded_values AS (
    SELECT
        c.concept_id,
        cn.name as coded_value_name
    FROM {{ source('openmrs', 'concept') }} c
    INNER JOIN {{ source('openmrs', 'concept_name') }} cn 
        ON c.concept_id = cn.concept_id
    WHERE c.retired = 0
      AND cn.voided = 0
      AND cn.locale = 'en'
      AND cn.concept_name_type = 'FULLY_SPECIFIED'
),

encounters AS (
    SELECT
        encounter_id,
        location_id,
        encounter_datetime
    FROM {{ source('openmrs', 'encounter') }}
    WHERE voided = 0
),

locations AS (
    SELECT
        location_id,
        name as location_name
    FROM {{ source('openmrs', 'location') }}
    WHERE retired = 0
)

SELECT
    {{ var('key_prefix') }} * 100000000 + so.obs_id as obs_id,
    {{ var('key_prefix') }} * 100000000 + so.patient_id as patient_id,
    {{ var('key_prefix') }} * 100000000 + so.encounter_id as encounter_id,
    so.obs_id as source_obs_id,
    so.patient_id as source_patient_id,
    so.encounter_id as source_encounter_id,
    c.concept_name as concept,
    so.concept_id,
    DATE(so.obs_datetime) as visit_date,
    so.obs_datetime,
    so.obs_group_id,
    cv.coded_value_name as value_coded_name,
    so.value_coded,
    so.value_numeric,
    so.value_datetime,
    so.value_text,
    so.value_drug,
    so.comments,
    l.location_name as location,
    e.location_id,
    so.obs_uuid
FROM source_obs so
LEFT JOIN concepts c ON so.concept_id = c.concept_id
LEFT JOIN coded_values cv ON so.value_coded = cv.concept_id
LEFT JOIN encounters e ON so.encounter_id = e.encounter_id
LEFT JOIN locations l ON e.location_id = l.location_id
