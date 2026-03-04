-- Extracts all obs that are groups
select
    o.obs_id as obs_group_id,
    o.uuid as uuid,
    o.concept_id as concept_id,
    date(o.obs_datetime) as obs_group_date,
    time(o.obs_datetime) as obs_group_time,
    e.encounter_id,
    e.encounter_type as encounter_type_id,
    e.location_id,
    p.person_id as patient_id,
    o.date_created
from {{ source('openmrs', 'obs') }} o
inner join {{ source('openmrs', 'person') }} p on o.person_id = p.person_id
left join {{ source('openmrs', 'encounter') }} e on o.encounter_id = e.encounter_id
where o.voided = 0
  and p.voided = 0
  and o.obs_id in (select distinct obs_group_id from {{ source('openmrs', 'obs') }})
