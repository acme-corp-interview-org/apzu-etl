-- Lookup table mapping location_id to location name
select
    l.location_id as source_key,
    l.name as target_value
from {{ source('openmrs', 'location') }} l
