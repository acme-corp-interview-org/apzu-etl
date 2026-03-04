-- Extracts at most one identifier per patient, favoring preferred, then date created
select
    p.uuid as patient_uuid,
    i.identifier
from {{ source('openmrs', 'person') }} p
left join {{ source('openmrs', 'patient_identifier') }} i on p.person_id = i.patient_id
where i.patient_identifier_id = (
    select i2.patient_identifier_id
    from {{ source('openmrs', 'patient_identifier') }} i2
    where i2.voided = 0
      and i2.patient_id = p.person_id
    order by i2.preferred desc, i2.date_created desc
    limit 1
)
order by p.uuid
