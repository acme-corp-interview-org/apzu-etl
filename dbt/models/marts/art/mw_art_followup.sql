{{
    config(
        materialized='table',
        tags=['marts', 'art', 'followup']
    )
}}

/*
    Mart model for mw_art_followup table.
    This replaces the Pentaho transformation import-into-mw-art-followup.ktr
    
    Pattern: Merge Join Pattern
    - Base encounters filtered by ART_FOLLOWUP type
    - LEFT OUTER JOIN with multiple observation concepts
    - Denormalizes EAV model into wide table format
    
    Source: stg_openmrs__encounters, stg_openmrs__observations
    Target: mw_art_followup warehouse table
*/

with encounters as (
    select * from {{ ref('stg_openmrs__encounters') }}
    where encounter_type = 'ART_FOLLOWUP'
),

observations as (
    select * from {{ ref('stg_openmrs__observations') }}
),

followup_data as (
    select
        e.patient_id,
        e.visit_date,
        e.location,
        max(case when o.concept = 'Appointment date' then o.value_datetime end) as next_appointment_date,
        max(case when o.concept = 'ART drugs received' then o.value_coded end) as art_drugs_received,
        max(case when o.concept = 'Pregnant or lactating' then o.value_coded end) as pregnant_or_lactating,
        max(case when o.concept = 'TB status' then o.value_coded end) as tb_status,
        max(case when o.concept = 'Number of doses missed' then o.value_numeric end) as doses_missed,
        max(case when o.concept = 'Pill count' then o.value_numeric end) as pill_count,
        max(case when o.concept = 'No side effects' then o.value_coded end) as no_side_effect,
        max(case when o.concept = 'Peripheral neuropathy' then o.value_coded end) as peripheral_neuropathy_side_effect,
        max(case when o.concept = 'Hepatitis' then o.value_coded end) as hepatitis_side_effect,
        max(case when o.concept = 'Skin rash' then o.value_coded end) as skin_rash_side_effect,
        max(case when o.concept = 'Lipodystrophy' then o.value_coded end) as lipodystrophy_side_effect,
        max(case when o.concept = 'Other side effect' then o.value_text end) as other_side_effect,
        max(case when o.concept = 'ART regimen' then o.value_coded end) as art_regimen,
        max(case when o.concept = 'Height (cm)' then o.value_numeric end) as height,
        max(case when o.concept = 'Weight (kg)' then o.value_numeric end) as weight,
        max(case when o.concept = 'ARVs given' then o.value_numeric end) as arvs_given,
        max(case when o.concept = 'ARVs given to' then o.value_coded end) as arvs_given_to,
        max(case when o.concept = 'Cotrimoxazole 960mg' then o.value_coded end) as ctx_960,
        max(case when o.concept = 'Cotrimoxazole 960mg pills' then o.value_numeric end) as ctx_960_pills,
        max(case when o.concept = 'Isoniazid 300mg' then o.value_coded end) as inh_300,
        max(case when o.concept = 'Isoniazid 300mg pills' then o.value_numeric end) as inh_300_pills,
        max(case when o.concept = 'Rifapentine 150mg' then o.value_coded end) as rfp_150,
        max(case when o.concept = 'Rifapentine 150mg pills' then o.value_numeric end) as rfp_150_pills,
        max(case when o.concept = 'Rifapentine/Isoniazid' then o.value_coded end) as rfp_inh,
        max(case when o.concept = 'Rifapentine/Isoniazid pills' then o.value_numeric end) as rfp_inh_pills,
        max(case when o.concept = 'Pyridoxine' then o.value_coded end) as pyridoxine,
        max(case when o.concept = 'Pyridoxine pills' then o.value_numeric end) as pyridoxine_pills,
        max(case when o.concept = 'Depo-Provera given' then o.value_coded end) as depo_given,
        max(case when o.concept = 'Systolic blood pressure' then o.value_numeric end) as systolic_bp,
        max(case when o.concept = 'Diastolic blood pressure' then o.value_numeric end) as diastolic_bp,
        max(case when o.concept = 'Condoms given' then o.value_coded end) as condoms_given
    from encounters e
    left join observations o on e.encounter_id = o.encounter_id
    group by e.patient_id, e.visit_date, e.location
),

final as (
    select
        row_number() over (order by patient_id, visit_date) as art_followup_visit_id,
        patient_id,
        visit_date,
        location,
        next_appointment_date,
        art_drugs_received,
        pregnant_or_lactating,
        tb_status,
        doses_missed,
        pill_count,
        no_side_effect,
        peripheral_neuropathy_side_effect,
        hepatitis_side_effect,
        skin_rash_side_effect,
        lipodystrophy_side_effect,
        other_side_effect,
        art_regimen,
        height,
        weight,
        arvs_given,
        arvs_given_to,
        ctx_960,
        ctx_960_pills,
        inh_300,
        inh_300_pills,
        rfp_150,
        rfp_150_pills,
        rfp_inh,
        rfp_inh_pills,
        pyridoxine,
        pyridoxine_pills,
        depo_given,
        systolic_bp,
        diastolic_bp,
        condoms_given
    from followup_data
)

select * from final
