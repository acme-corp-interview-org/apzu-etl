-- Extracts at most one attribute of each type per person, favoring most recently created
-- Assumes no more than one non-voided attribute of a given type per patient
select
    p.uuid as person_uuid,
    t.name,
    t.format,
    a.value
from {{ source('openmrs', 'person') }} p
left join {{ source('openmrs', 'person_attribute') }} a on p.person_id = a.person_id
left join {{ source('openmrs', 'person_attribute_type') }} t
    on a.person_attribute_type_id = t.person_attribute_type_id
where a.person_attribute_id = (
    select a2.person_attribute_id
    from {{ source('openmrs', 'person_attribute') }} a2
    where a2.voided = 0
      and a2.person_id = p.person_id
      and a2.person_attribute_type_id = t.person_attribute_type_id
    order by a2.date_created desc
    limit 1
)
order by p.uuid
