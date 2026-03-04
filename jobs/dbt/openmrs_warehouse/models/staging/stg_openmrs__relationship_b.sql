-- Extracts relationships for patients who are person_b
select
    r.relationship_id,
    r.uuid as uuid,
    p.person_id as patient_id,
    t.b_is_to_a as patient_role,
    t.a_is_to_b as related_person_role,
    rp.uuid as related_person_uuid,
    r.start_date,
    r.end_date,
    r.date_created
from {{ source('openmrs', 'relationship') }} r
inner join {{ source('openmrs', 'person') }} p on p.person_id = r.person_b
inner join {{ source('openmrs', 'patient') }} pa on pa.patient_id = p.person_id
inner join {{ source('openmrs', 'person') }} rp on rp.person_id = r.person_a
inner join {{ source('openmrs', 'relationship_type') }} t
    on t.relationship_type_id = r.relationship
where t.b_is_to_a is not null
  and r.person_a is not null
  and r.person_b is not null
  and r.voided = 0
  and p.voided = 0
  and pa.voided = 0
  and rp.voided = 0
order by rp.uuid
