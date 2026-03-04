-- Lookup table mapping form_id to form name
select
    form_id as source_key,
    name as target_value
from {{ source('openmrs', 'form') }}
