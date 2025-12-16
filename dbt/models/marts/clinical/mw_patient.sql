{{
    config(
        materialized='table',
        tags=['marts', 'clinical', 'patient']
    )
}}

with patient_demographics as (
    select * from {{ ref('int_patient_demographics') }}
),

phone_numbers as (
    select
        patient_id,
        value_text as phone_number
    from {{ ref('stg_omrs_obs') }}
    where concept = 'Phone number'
    qualify row_number() over (partition by patient_id order by obs_date desc) = 1
),

final as (
    select
        pd.patient_id,
        pd.identifier,
        split_part(pd.identifier, ' ', 1) as first_name,
        split_part(pd.identifier, ' ', -1) as last_name,
        pd.gender,
        pd.birthdate,
        pd.birthdate_estimated,
        pn.phone_number,
        pd.district,
        pd.traditional_authority,
        pd.village,
        pd.chw,
        pd.dead,
        pd.death_date,
        pd.patient_uuid
    from patient_demographics pd
    left join phone_numbers pn on pd.patient_id = pn.patient_id
)

select * from final
