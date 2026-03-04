-- Lookup table mapping visit_type_id to visit type name
select
    visit_type_id as source_key,
    name as target_value
from {{ source('openmrs', 'visit_type') }}
