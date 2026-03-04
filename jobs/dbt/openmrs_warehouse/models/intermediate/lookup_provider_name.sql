-- Lookup table for provider names
-- Retrieves first non-null name: linked person name > provider name > identifier > 'Unknown'
select
    p.uuid,
    coalesce(
        concat_ws(' ', n.given_name, n.middle_name, n.family_name_prefix, n.family_name, n.family_name2, n.family_name_suffix),
        p.name,
        p.identifier,
        'Unknown'
    ) as provider_name
from {{ source('openmrs', 'provider') }} p
left join {{ source('openmrs', 'person_name') }} n on p.person_id = n.person_id
    and n.person_name_id = (
        select n2.person_name_id
        from {{ source('openmrs', 'person_name') }} n2
        where n2.voided = 0
          and n2.person_id = p.person_id
        order by n2.preferred desc, n2.date_created desc
        limit 1
    )
order by p.uuid
