-- Extracts all patient programs (excludes null enrollment dates)
select
    pp.patient_program_id as program_enrollment_id,
    pp.uuid,
    p.person_id as patient_id,
    pg.concept_id as program_concept_id,
    pp.date_enrolled as enrollment_date,
    case
        when p.birthdate is null or pp.date_enrolled is null then null
        else timestampdiff(year, p.birthdate, pp.date_enrolled)
    end as age_years_at_enrollment,
    case
        when p.birthdate is null or pp.date_enrolled is null then null
        else timestampdiff(month, p.birthdate, pp.date_enrolled)
    end as age_months_at_enrollment,
    pp.location_id,
    pp.date_completed as completion_date,
    case
        when p.birthdate is null or pp.date_enrolled is null then null
        else timestampdiff(year, p.birthdate, pp.date_completed)
    end as age_years_at_completion,
    case
        when p.birthdate is null or pp.date_enrolled is null then null
        else timestampdiff(month, p.birthdate, pp.date_completed)
    end as age_months_at_completion,
    pp.outcome_concept_id
from {{ source('openmrs', 'person') }} p
inner join {{ source('openmrs', 'patient_program') }} pp on p.person_id = pp.patient_id
inner join {{ source('openmrs', 'program') }} pg on pp.program_id = pg.program_id
where pp.voided = 0
  and p.voided = 0
  and pp.date_enrolled is not null
