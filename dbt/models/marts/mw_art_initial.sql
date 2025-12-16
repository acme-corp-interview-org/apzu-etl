-- Mart model for ART initial visits
-- Replaces: jobs/pentaho/malawi/transforms/import-into-mw-art-initial.ktr
-- Target table: mw_art_initial

{{ config(
    materialized='table',
    tags=['marts', 'art']
) }}

WITH base_encounters AS (
    SELECT
        encounter_id,
        patient_id,
        visit_date,
        location
    FROM {{ ref('stg_omrs_encounter') }}
    WHERE encounter_type = 'ART_INITIAL'
),

-- Transfer in date observation
transfer_in_date_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_datetime as transfer_in_date
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Date of transfer in'
),

-- Pregnant or lactating observation
pregnant_lactating_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as pregnant_or_lactating
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Pregnant or lactating'
),

-- WHO stage observation
who_stage_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as who_stage
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'WHO clinical stage'
),

-- CD4 count observation
cd4_count_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as cd4_count
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'CD4 count'
),

-- Height observation
height_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as height
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Height (cm)'
),

-- Weight observation
weight_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as weight
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Weight (kg)'
),

-- KS observation
ks_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as ks
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Kaposi sarcoma'
),

-- TB status observation
tb_status_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as tb_status
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'TB status'
),

-- ART regimen observation
art_regimen_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as art_regimen
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Malawi Antiretroviral drugs received'
),

-- Reason for starting ART observation
reason_for_art_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as reason_for_starting_art
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Reason for starting ARVs'
)

SELECT
    ROW_NUMBER() OVER (ORDER BY e.patient_id, e.visit_date) as art_initial_visit_id,
    e.patient_id,
    e.visit_date,
    e.location,
    tid.transfer_in_date,
    pl.pregnant_or_lactating,
    ws.who_stage,
    cd4.cd4_count,
    h.height,
    w.weight,
    ks.ks,
    ts.tb_status,
    ar.art_regimen,
    rfa.reason_for_starting_art
FROM base_encounters e
LEFT JOIN transfer_in_date_obs tid ON e.patient_id = tid.patient_id AND e.visit_date = tid.visit_date AND e.location = tid.location
LEFT JOIN pregnant_lactating_obs pl ON e.patient_id = pl.patient_id AND e.visit_date = pl.visit_date AND e.location = pl.location
LEFT JOIN who_stage_obs ws ON e.patient_id = ws.patient_id AND e.visit_date = ws.visit_date AND e.location = ws.location
LEFT JOIN cd4_count_obs cd4 ON e.patient_id = cd4.patient_id AND e.visit_date = cd4.visit_date AND e.location = cd4.location
LEFT JOIN height_obs h ON e.patient_id = h.patient_id AND e.visit_date = h.visit_date AND e.location = h.location
LEFT JOIN weight_obs w ON e.patient_id = w.patient_id AND e.visit_date = w.visit_date AND e.location = w.location
LEFT JOIN ks_obs ks ON e.patient_id = ks.patient_id AND e.visit_date = ks.visit_date AND e.location = ks.location
LEFT JOIN tb_status_obs ts ON e.patient_id = ts.patient_id AND e.visit_date = ts.visit_date AND e.location = ts.location
LEFT JOIN art_regimen_obs ar ON e.patient_id = ar.patient_id AND e.visit_date = ar.visit_date AND e.location = ar.location
LEFT JOIN reason_for_art_obs rfa ON e.patient_id = rfa.patient_id AND e.visit_date = rfa.visit_date AND e.location = rfa.location
