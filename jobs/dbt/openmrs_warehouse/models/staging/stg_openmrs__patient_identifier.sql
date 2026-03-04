-- Extracts all patient identifiers
select
    i.patient_identifier_id,
    i.uuid as uuid,
    p.patient_id,
    i.identifier_type,
    i.identifier,
    i.location_id,
    i.date_created
from {{ source('openmrs', 'patient') }} p
left join {{ source('openmrs', 'patient_identifier') }} i on i.patient_id = p.patient_id
where i.voided = 0
  and p.voided = 0
  and i.identifier is not null
  and i.identifier != ''
