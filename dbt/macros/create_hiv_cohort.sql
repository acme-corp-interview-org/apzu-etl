-- Macro to create HIV cohort for analysis
-- Replaces: jobs/pentaho/malawi/schema/procedure/create_hiv_cohort.sql

{% macro create_hiv_cohort(start_date, end_date, location, birth_date_divider=365) %}

WITH last_facility_outcome AS (
    {{ create_last_art_outcome_at_facility(end_date, location) }}
),

patient_visit AS (
    SELECT
        patient_id,
        visit_date as followup_visit_date,
        next_appointment_date as last_appt_date,
        art_regimen,
        pregnant_or_lactating,
        systolic_bp,
        diastolic_bp
    FROM {{ ref('mw_art_followup') }}
    WHERE visit_date <= '{{ end_date }}'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY patient_id ORDER BY visit_date DESC) = 1
),

patient_initial_visit AS (
    SELECT
        patient_id,
        visit_date as initial_visit_date,
        pregnant_or_lactating as initial_pregnant_or_lactating,
        transfer_in_date
    FROM {{ ref('mw_art_initial') }}
    WHERE visit_date <= '{{ end_date }}'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY patient_id ORDER BY visit_date DESC) = 1
),

last_ipt_visit AS (
    SELECT
        patient_id,
        visit_date as last_ipt_date,
        inh_300 as last_inh_300,
        inh_300_pills as last_inh_300_pills,
        rfp_150 as last_rfp_150,
        rfp_150_pills as last_rfp_150_pills,
        rfp_inh as last_rfp_inh,
        rfp_inh_pills as last_rfp_inh_pills
    FROM {{ ref('mw_art_followup') }}
    WHERE visit_date BETWEEN '{{ start_date }}' AND '{{ end_date }}'
      AND (inh_300 IS NOT NULL OR inh_300_pills IS NOT NULL 
           OR rfp_150 IS NOT NULL OR rfp_150_pills IS NOT NULL 
           OR rfp_inh IS NOT NULL OR rfp_inh_pills IS NOT NULL)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY patient_id ORDER BY visit_date DESC) = 1
),

first_ipt_visit AS (
    SELECT
        patient_id,
        visit_date as first_ipt_date,
        inh_300 as first_inh_300,
        inh_300_pills as first_inh_300_pills,
        rfp_150 as first_rfp_150,
        rfp_150_pills as first_rfp_150_pills,
        rfp_inh as first_rfp_inh,
        rfp_inh_pills as first_rfp_inh_pills
    FROM {{ ref('mw_art_followup') }}
    WHERE visit_date BETWEEN '{{ start_date }}' AND '{{ end_date }}'
      AND (inh_300 IS NOT NULL OR inh_300_pills IS NOT NULL 
           OR rfp_150 IS NOT NULL OR rfp_150_pills IS NOT NULL 
           OR rfp_inh IS NOT NULL OR rfp_inh_pills IS NOT NULL)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY patient_id ORDER BY visit_date ASC) = 1
),

previous_ipt_visit AS (
    SELECT
        patient_id,
        visit_date as previous_ipt_date,
        inh_300 as previous_inh_300,
        inh_300_pills as previous_inh_300_pills,
        rfp_150 as previous_rfp_150,
        rfp_150_pills as previous_rfp_150_pills,
        rfp_inh as previous_rfp_inh,
        rfp_inh_pills as previous_rfp_inh_pills
    FROM {{ ref('mw_art_followup') }}
    WHERE visit_date < '{{ start_date }}'
      AND (inh_300 IS NOT NULL OR inh_300_pills IS NOT NULL 
           OR rfp_150 IS NOT NULL OR rfp_150_pills IS NOT NULL 
           OR rfp_inh IS NOT NULL OR rfp_inh_pills IS NOT NULL)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY patient_id ORDER BY visit_date DESC) = 1
),

arv_identifiers AS (
    SELECT
        patient_id,
        identifier,
        location
    FROM {{ ref('stg_omrs_patient_identifier') }}
    WHERE type = 'ARV Number'
)

SELECT
    ROW_NUMBER() OVER (ORDER BY mwp.patient_id) as id,
    mwp.patient_id,
    opi.identifier,
    ops.state,
    ops.start_date,
    mwp.gender,
    CASE 
        WHEN ops.state = 'On antiretrovirals' 
        THEN FLOOR(DATEDIFF('{{ end_date }}', mwp.birthdate) / {{ birth_date_divider }})
        ELSE FLOOR(DATEDIFF(ops.start_date, mwp.birthdate) / {{ birth_date_divider }})
    END as age,
    ops.location,
    pv.last_appt_date,
    pv.art_regimen as current_regimen,
    pv.pregnant_or_lactating,
    piv.initial_pregnant_or_lactating,
    piv.initial_visit_date,
    piv.transfer_in_date,
    fiv.first_ipt_date,
    fiv.first_inh_300,
    fiv.first_inh_300_pills,
    fiv.first_rfp_150,
    fiv.first_rfp_150_pills,
    fiv.first_rfp_inh,
    fiv.first_rfp_inh_pills,
    liv.last_inh_300,
    liv.last_inh_300_pills,
    liv.last_rfp_150,
    liv.last_rfp_150_pills,
    liv.last_rfp_inh,
    liv.last_rfp_inh_pills,
    liv.last_ipt_date,
    prv.previous_inh_300,
    prv.previous_inh_300_pills,
    prv.previous_rfp_150,
    prv.previous_rfp_150_pills,
    prv.previous_rfp_inh,
    prv.previous_rfp_inh_pills,
    prv.previous_ipt_date,
    pv.systolic_bp,
    pv.diastolic_bp,
    pv.followup_visit_date
FROM {{ ref('mw_patient') }} mwp
LEFT JOIN patient_visit pv ON pv.patient_id = mwp.patient_id
LEFT JOIN last_ipt_visit liv ON liv.patient_id = mwp.patient_id
LEFT JOIN first_ipt_visit fiv ON fiv.patient_id = mwp.patient_id
LEFT JOIN previous_ipt_visit prv ON prv.patient_id = mwp.patient_id
LEFT JOIN patient_initial_visit piv ON piv.patient_id = mwp.patient_id
INNER JOIN arv_identifiers opi ON mwp.patient_id = opi.patient_id
INNER JOIN last_facility_outcome ops ON opi.patient_id = ops.patient_id AND opi.location = ops.location

{% endmacro %}
