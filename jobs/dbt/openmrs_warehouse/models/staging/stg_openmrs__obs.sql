-- Extracts all obs
-- NOTE: value_boolean was removed in platform 2.0 and has no obs values on any systems
select
    o.obs_id,
    o.uuid as uuid,
    o.concept_id as concept_id,
    date(o.obs_datetime) as obs_date,
    time(o.obs_datetime) as obs_time,
    e.encounter_id,
    e.encounter_type as encounter_type_id,
    e.location_id,
    e.form_id,
    p.person_id as patient_id,
    o.value_coded as value_coded_id,
    o.value_drug as value_drug_id,
    o.value_numeric,
    date(o.value_datetime) as value_date,
    o.value_text,
    o.comments,
    o.obs_group_id,
    ifnull(og.is_obs_group, 0) as is_obs_group,
    case
        when p.birthdate is null or o.obs_datetime is null then null
        else timestampdiff(year, p.birthdate, o.obs_datetime)
    end as age_years_at_obs,
    case
        when p.birthdate is null or o.obs_datetime is null then null
        else timestampdiff(month, p.birthdate, o.obs_datetime)
    end as age_months_at_obs,
    o.date_created
from {{ source('openmrs', 'obs') }} o
inner join {{ source('openmrs', 'person') }} p on o.person_id = p.person_id
left join {{ source('openmrs', 'encounter') }} e on o.encounter_id = e.encounter_id
left join (
    select distinct obs_group_id, 1 as is_obs_group
    from {{ source('openmrs', 'obs') }}
    where obs_group_id is not null
) og on og.obs_group_id = o.obs_id
where o.voided = 0
  and p.voided = 0
