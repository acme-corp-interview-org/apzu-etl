{{
    config(
        materialized='table',
        tags=['intermediate', 'art', 'clinical']
    )
}}

with encounters as (
    select * from {{ ref('stg_omrs_encounter') }}
    where encounter_type in ('ART_FOLLOWUP', 'ART_INITIAL', 'ART FOLLOWUP', 'ART INITIAL')
),

observations as (
    select * from {{ ref('stg_omrs_obs') }}
),

art_drugs as (
    select
        patient_id,
        encounter_id,
        obs_date as visit_date,
        location,
        value_text as art_drugs_received
    from observations
    where concept = 'ART drugs received'
),

next_appointment as (
    select
        patient_id,
        encounter_id,
        obs_date as visit_date,
        location,
        value_datetime as next_appointment_date
    from observations
    where concept = 'Appointment date'
),

pregnant_lactating as (
    select
        patient_id,
        encounter_id,
        obs_date as visit_date,
        location,
        value_coded as pregnant_or_lactating
    from observations
    where concept = 'Pregnant or lactating'
),

tb_status as (
    select
        patient_id,
        encounter_id,
        obs_date as visit_date,
        location,
        value_coded as tb_status
    from observations
    where concept = 'TB status'
),

height as (
    select
        patient_id,
        encounter_id,
        obs_date as visit_date,
        location,
        value_numeric as height
    from observations
    where concept = 'Height (cm)'
),

weight as (
    select
        patient_id,
        encounter_id,
        obs_date as visit_date,
        location,
        value_numeric as weight
    from observations
    where concept = 'Weight (kg)'
),

final as (
    select
        e.encounter_id,
        e.patient_id,
        e.visit_date,
        e.location,
        e.encounter_type,
        ad.art_drugs_received,
        na.next_appointment_date,
        pl.pregnant_or_lactating,
        ts.tb_status,
        h.height,
        w.weight
    from encounters e
    left join art_drugs ad on e.encounter_id = ad.encounter_id
    left join next_appointment na on e.encounter_id = na.encounter_id
    left join pregnant_lactating pl on e.encounter_id = pl.encounter_id
    left join tb_status ts on e.encounter_id = ts.encounter_id
    left join height h on e.encounter_id = h.encounter_id
    left join weight w on e.encounter_id = w.encounter_id
)

select * from final
