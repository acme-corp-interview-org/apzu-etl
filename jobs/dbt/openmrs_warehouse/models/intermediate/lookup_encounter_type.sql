-- Lookup table mapping encounter_type_id to encounter type name
select
    encounter_type_id as source_key,
    name as target_value
from {{ source('openmrs', 'encounter_type') }}
