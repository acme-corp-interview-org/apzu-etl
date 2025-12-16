{{
    config(
        materialized='table',
        tags=['marts', 'clinical', 'art']
    )
}}

with art_encounters as (
    select * from {{ ref('int_art_encounters') }}
    where encounter_type in ('ART_FOLLOWUP', 'ART FOLLOWUP')
),

observations as (
    select * from {{ ref('stg_omrs_obs') }}
),

doses_missed as (
    select
        encounter_id,
        value_numeric as doses_missed
    from observations
    where concept = 'Doses missed'
),

pill_count as (
    select
        encounter_id,
        value_numeric as pill_count
    from observations
    where concept = 'Pill count'
),

side_effects as (
    select
        encounter_id,
        max(case when concept = 'No side effects' then value_coded end) as no_side_effect,
        max(case when concept = 'Peripheral neuropathy' then value_coded end) as peripheral_neuropathy_side_effect,
        max(case when concept = 'Hepatitis' then value_coded end) as hepatitis_side_effect,
        max(case when concept = 'Skin rash' then value_coded end) as skin_rash_side_effect,
        max(case when concept = 'Lipodystrophy' then value_coded end) as lipodystrophy_side_effect,
        max(case when concept = 'Other side effect' then value_coded end) as other_side_effect
    from observations
    where concept in ('No side effects', 'Peripheral neuropathy', 'Hepatitis', 'Skin rash', 'Lipodystrophy', 'Other side effect')
    group by encounter_id
),

art_regimen as (
    select
        encounter_id,
        value_text as art_regimen
    from observations
    where concept = 'ART regimen'
),

arvs_given as (
    select
        encounter_id,
        value_numeric as arvs_given,
        value_text as arvs_given_to
    from observations
    where concept = 'ARVs given'
),

medications as (
    select
        encounter_id,
        max(case when concept = 'CTX 960' then value_coded end) as ctx_960,
        max(case when concept = 'CTX 960 pills' then value_numeric end) as ctx_960_pills,
        max(case when concept = 'INH 300' then value_coded end) as inh_300,
        max(case when concept = 'INH 300 pills' then value_numeric end) as inh_300_pills,
        max(case when concept = 'RFP 150' then value_coded end) as rfp_150,
        max(case when concept = 'RFP 150 pills' then value_numeric end) as rfp_150_pills,
        max(case when concept = 'RFP/INH' then value_coded end) as rfp_inh,
        max(case when concept = 'RFP/INH pills' then value_numeric end) as rfp_inh_pills,
        max(case when concept = 'Pyridoxine' then value_coded end) as pyridoxine,
        max(case when concept = 'Pyridoxine pills' then value_numeric end) as pyridoxine_pills
    from observations
    where concept in ('CTX 960', 'CTX 960 pills', 'INH 300', 'INH 300 pills', 'RFP 150', 'RFP 150 pills', 'RFP/INH', 'RFP/INH pills', 'Pyridoxine', 'Pyridoxine pills')
    group by encounter_id
),

vitals as (
    select
        encounter_id,
        max(case when concept = 'Systolic blood pressure' then value_numeric end) as systolic_bp,
        max(case when concept = 'Diastolic blood pressure' then value_numeric end) as diastolic_bp
    from observations
    where concept in ('Systolic blood pressure', 'Diastolic blood pressure')
    group by encounter_id
),

other_obs as (
    select
        encounter_id,
        max(case when concept = 'Depo given' then value_coded end) as depo_given,
        max(case when concept = 'Condoms given' then value_coded end) as condoms_given
    from observations
    where concept in ('Depo given', 'Condoms given')
    group by encounter_id
),

final as (
    select
        row_number() over (order by ae.patient_id, ae.visit_date) as art_followup_visit_id,
        ae.patient_id,
        ae.visit_date,
        ae.location,
        ae.next_appointment_date,
        ae.art_drugs_received,
        ae.pregnant_or_lactating,
        ae.tb_status,
        dm.doses_missed,
        pc.pill_count,
        se.no_side_effect,
        se.peripheral_neuropathy_side_effect,
        se.hepatitis_side_effect,
        se.skin_rash_side_effect,
        se.lipodystrophy_side_effect,
        se.other_side_effect,
        ar.art_regimen,
        ae.height,
        ae.weight,
        ag.arvs_given,
        ag.arvs_given_to,
        m.ctx_960,
        m.ctx_960_pills,
        m.inh_300,
        m.inh_300_pills,
        m.rfp_150,
        m.rfp_150_pills,
        m.rfp_inh,
        m.rfp_inh_pills,
        m.pyridoxine,
        m.pyridoxine_pills,
        oo.depo_given,
        v.systolic_bp,
        v.diastolic_bp,
        oo.condoms_given
    from art_encounters ae
    left join doses_missed dm on ae.encounter_id = dm.encounter_id
    left join pill_count pc on ae.encounter_id = pc.encounter_id
    left join side_effects se on ae.encounter_id = se.encounter_id
    left join art_regimen ar on ae.encounter_id = ar.encounter_id
    left join arvs_given ag on ae.encounter_id = ag.encounter_id
    left join medications m on ae.encounter_id = m.encounter_id
    left join vitals v on ae.encounter_id = v.encounter_id
    left join other_obs oo on ae.encounter_id = oo.encounter_id
)

select * from final
