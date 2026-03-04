-- Extracts all patient states (excludes null enrollment dates and null state start dates)
select
    ps.patient_state_id as program_state_id,
    ps.uuid as uuid,
    pp.patient_program_id as program_enrollment_id,
    p.person_id as patient_id,
    pg.concept_id as program_concept_id,
    pw.concept_id as workflow_concept_id,
    pws.concept_id as state_concept_id,
    ps.start_date,
    case
        when p.birthdate is null or ps.start_date is null then null
        else timestampdiff(year, p.birthdate, ps.start_date)
    end as age_years_at_start,
    case
        when p.birthdate is null or ps.start_date is null then null
        else timestampdiff(month, p.birthdate, ps.start_date)
    end as age_months_at_start,
    ps.end_date,
    case
        when p.birthdate is null or ps.start_date is null then null
        else timestampdiff(year, p.birthdate, ps.end_date)
    end as age_years_at_end,
    case
        when p.birthdate is null or ps.start_date is null then null
        else timestampdiff(month, p.birthdate, ps.end_date)
    end as age_months_at_end,
    pp.location_id
from {{ source('openmrs', 'person') }} p
inner join {{ source('openmrs', 'patient_program') }} pp on p.person_id = pp.patient_id
inner join {{ source('openmrs', 'patient_state') }} ps on ps.patient_program_id = pp.patient_program_id
inner join {{ source('openmrs', 'program_workflow_state') }} pws
    on ps.state = pws.program_workflow_state_id
inner join {{ source('openmrs', 'program_workflow') }} pw
    on pws.program_workflow_id = pw.program_workflow_id
inner join {{ source('openmrs', 'program') }} pg on pp.program_id = pg.program_id
where pp.voided = 0
  and p.voided = 0
  and ps.voided = 0
  and pp.date_enrolled is not null
  and ps.start_date is not null
