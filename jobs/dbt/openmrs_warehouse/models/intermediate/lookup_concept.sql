-- Lookup table mapping concept_id to preferred concept name
select
    c.concept_id as source_key,
    cn.name as target_value
from {{ source('openmrs', 'concept') }} c
left join {{ source('openmrs', 'concept_name') }} cn on c.concept_id = cn.concept_id
where cn.concept_name_id = (
    select cn2.concept_name_id
    from {{ source('openmrs', 'concept_name') }} cn2
    where cn2.voided = 0
      and cn2.concept_id = c.concept_id
    order by
        if(cn2.concept_name_type = 'FULLY_SPECIFIED', 0, 1),
        if(cn2.locale = 'en', 0, 1),
        cn2.locale_preferred
    limit 1
)
