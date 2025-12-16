-- Mart model for ART followup visits
-- Replaces: jobs/pentaho/malawi/transforms/import-into-mw-art-followup.ktr
-- Target table: mw_art_followup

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
    WHERE encounter_type = 'ART_FOLLOWUP'
),

-- Next appointment date observation
appointment_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_datetime as next_appointment_date
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Appointment date'
),

-- ART drugs received observation
art_drugs_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as art_drugs_received
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'ART drugs received'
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

-- Doses missed observation
doses_missed_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as doses_missed
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Number of HIV drug doses missed'
),

-- Pill count observation
pill_count_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as pill_count
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Pill count'
),

-- Side effects observation
side_effects_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as side_effects
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Malawi ART side effects'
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

-- ARVs given observation
arvs_given_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as arvs_given
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Number of days of ARVs given'
),

-- HIV preventive therapy observation
hiv_preventive_therapy_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as hiv_preventive_therapy
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'HIV preventive therapy'
),

-- Therapy pills observation
therapy_pills_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as therapy_pills
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Number of pills of preventive therapy'
),

-- Systolic BP observation
systolic_bp_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as systolic_bp
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Systolic blood pressure'
),

-- Diastolic BP observation
diastolic_bp_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as diastolic_bp
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Diastolic blood pressure'
),

-- INH 300 observation
inh_300_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as inh_300
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Isoniazid 300mg'
),

-- INH 300 pills observation
inh_300_pills_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as inh_300_pills
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Number of Isoniazid 300mg pills'
),

-- RFP 150 observation
rfp_150_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as rfp_150
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Rifapentine 150mg'
),

-- RFP 150 pills observation
rfp_150_pills_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as rfp_150_pills
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Number of Rifapentine 150mg pills'
),

-- RFP INH observation
rfp_inh_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_coded_name as rfp_inh
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Rifapentine/Isoniazid'
),

-- RFP INH pills observation
rfp_inh_pills_obs AS (
    SELECT
        patient_id,
        visit_date,
        location,
        value_numeric as rfp_inh_pills
    FROM {{ ref('stg_omrs_obs') }}
    WHERE concept = 'Number of Rifapentine/Isoniazid pills'
)

SELECT
    ROW_NUMBER() OVER (ORDER BY e.patient_id, e.visit_date) as art_followup_visit_id,
    e.patient_id,
    e.visit_date,
    e.location,
    a.next_appointment_date,
    ad.art_drugs_received,
    pl.pregnant_or_lactating,
    ts.tb_status,
    dm.doses_missed,
    pc.pill_count,
    se.side_effects,
    ar.art_regimen,
    h.height,
    w.weight,
    ag.arvs_given,
    hpt.hiv_preventive_therapy,
    tp.therapy_pills,
    sbp.systolic_bp,
    dbp.diastolic_bp,
    inh.inh_300,
    inhp.inh_300_pills,
    rfp.rfp_150,
    rfpp.rfp_150_pills,
    ri.rfp_inh,
    rip.rfp_inh_pills
FROM base_encounters e
LEFT JOIN appointment_obs a ON e.patient_id = a.patient_id AND e.visit_date = a.visit_date AND e.location = a.location
LEFT JOIN art_drugs_obs ad ON e.patient_id = ad.patient_id AND e.visit_date = ad.visit_date AND e.location = ad.location
LEFT JOIN pregnant_lactating_obs pl ON e.patient_id = pl.patient_id AND e.visit_date = pl.visit_date AND e.location = pl.location
LEFT JOIN tb_status_obs ts ON e.patient_id = ts.patient_id AND e.visit_date = ts.visit_date AND e.location = ts.location
LEFT JOIN doses_missed_obs dm ON e.patient_id = dm.patient_id AND e.visit_date = dm.visit_date AND e.location = dm.location
LEFT JOIN pill_count_obs pc ON e.patient_id = pc.patient_id AND e.visit_date = pc.visit_date AND e.location = pc.location
LEFT JOIN side_effects_obs se ON e.patient_id = se.patient_id AND e.visit_date = se.visit_date AND e.location = se.location
LEFT JOIN art_regimen_obs ar ON e.patient_id = ar.patient_id AND e.visit_date = ar.visit_date AND e.location = ar.location
LEFT JOIN height_obs h ON e.patient_id = h.patient_id AND e.visit_date = h.visit_date AND e.location = h.location
LEFT JOIN weight_obs w ON e.patient_id = w.patient_id AND e.visit_date = w.visit_date AND e.location = w.location
LEFT JOIN arvs_given_obs ag ON e.patient_id = ag.patient_id AND e.visit_date = ag.visit_date AND e.location = ag.location
LEFT JOIN hiv_preventive_therapy_obs hpt ON e.patient_id = hpt.patient_id AND e.visit_date = hpt.visit_date AND e.location = hpt.location
LEFT JOIN therapy_pills_obs tp ON e.patient_id = tp.patient_id AND e.visit_date = tp.visit_date AND e.location = tp.location
LEFT JOIN systolic_bp_obs sbp ON e.patient_id = sbp.patient_id AND e.visit_date = sbp.visit_date AND e.location = sbp.location
LEFT JOIN diastolic_bp_obs dbp ON e.patient_id = dbp.patient_id AND e.visit_date = dbp.visit_date AND e.location = dbp.location
LEFT JOIN inh_300_obs inh ON e.patient_id = inh.patient_id AND e.visit_date = inh.visit_date AND e.location = inh.location
LEFT JOIN inh_300_pills_obs inhp ON e.patient_id = inhp.patient_id AND e.visit_date = inhp.visit_date AND e.location = inhp.location
LEFT JOIN rfp_150_obs rfp ON e.patient_id = rfp.patient_id AND e.visit_date = rfp.visit_date AND e.location = rfp.location
LEFT JOIN rfp_150_pills_obs rfpp ON e.patient_id = rfpp.patient_id AND e.visit_date = rfpp.visit_date AND e.location = rfpp.location
LEFT JOIN rfp_inh_obs ri ON e.patient_id = ri.patient_id AND e.visit_date = ri.visit_date AND e.location = ri.location
LEFT JOIN rfp_inh_pills_obs rip ON e.patient_id = rip.patient_id AND e.visit_date = rip.visit_date AND e.location = rip.location
