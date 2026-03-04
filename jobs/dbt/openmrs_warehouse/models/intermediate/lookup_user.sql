-- Lookup table mapping user_id to username
select
    user_id as source_key,
    coalesce(username, system_id) as target_value
from {{ source('openmrs', 'users') }}
