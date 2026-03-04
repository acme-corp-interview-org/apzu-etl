-- Extracts basic attributes of a patient from the patient and person tables
-- Excludes birthtime since it is not collected directly
select
    n.person_id as patient_id,
    n.uuid as patient_uuid,
    n.gender,
    n.birthdate,
    n.birthdate_estimated,
    n.dead,
    n.death_date,
    case
        when n.birthdate is null or n.death_date is null then null
        else timestampdiff(year, n.birthdate, n.death_date)
    end as age_years_at_death,
    case
        when n.birthdate is null or n.death_date is null then null
        else timestampdiff(month, n.birthdate, n.death_date)
    end as age_months_at_death,
    n.cause_of_death as cause_of_death_id,
    p.date_created
from {{ source('openmrs', 'patient') }} p
inner join {{ source('openmrs', 'person') }} n on p.patient_id = n.person_id
where p.voided = 0
  and n.voided = 0
order by n.uuid
