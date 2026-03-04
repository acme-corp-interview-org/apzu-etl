-- Extracts all encounters
select
    e.encounter_id,
    e.uuid as uuid,
    e.location_id,
    e.encounter_type as encounter_type_id,
    e.form_id,
    date(e.encounter_datetime) as encounter_date,
    time(e.encounter_datetime) as encounter_time,
    e.patient_id,
    case
        when p.birthdate is null or e.encounter_datetime is null then null
        else timestampdiff(year, p.birthdate, e.encounter_datetime)
    end as age_years_at_encounter,
    case
        when p.birthdate is null or e.encounter_datetime is null then null
        else timestampdiff(month, p.birthdate, e.encounter_datetime)
    end as age_months_at_encounter,
    e.date_created,
    e.creator,
    e.visit_id
from {{ source('openmrs', 'encounter') }} e
inner join {{ source('openmrs', 'person') }} p on e.patient_id = p.person_id
where e.voided = 0
  and p.voided = 0
order by e.uuid
