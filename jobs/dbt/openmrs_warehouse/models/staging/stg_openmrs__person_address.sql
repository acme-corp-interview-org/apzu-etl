-- Extracts at most one address per person, favoring preferred, then most recently created
select
    p.uuid as patient_uuid,
    a.country,
    a.postal_code,
    a.state_province,
    a.county_district,
    a.city_village,
    a.address1,
    a.address2,
    a.address3,
    a.address4,
    a.address5,
    a.address6,
    a.latitude,
    a.longitude
from {{ source('openmrs', 'person') }} p
left join {{ source('openmrs', 'person_address') }} a on p.person_id = a.person_id
where a.person_address_id = (
    select a2.person_address_id
    from {{ source('openmrs', 'person_address') }} a2
    where a2.voided = 0
      and a2.person_id = p.person_id
    order by a2.preferred desc, a2.date_created desc
    limit 1
)
order by p.uuid
