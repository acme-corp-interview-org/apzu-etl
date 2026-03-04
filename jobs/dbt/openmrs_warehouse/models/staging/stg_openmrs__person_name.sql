-- Extracts at most one name per person, favoring preferred, then most recently created
-- Combines first/last name fields; excludes prefix and degree
select
    p.uuid as person_uuid,
    n.given_name as first_name,
    n.middle_name as middle_name,
    concat_ws(' ', n.family_name_prefix, n.family_name, n.family_name2, n.family_name_suffix) as last_name
from {{ source('openmrs', 'person') }} p
left join {{ source('openmrs', 'person_name') }} n on p.person_id = n.person_id
where n.person_name_id = (
    select n2.person_name_id
    from {{ source('openmrs', 'person_name') }} n2
    where n2.voided = 0
      and n2.person_id = p.person_id
    order by n2.preferred desc, n2.date_created desc
    limit 1
)
order by p.uuid
