-- Lookup table mapping patient_identifier_type_id to identifier type name
select
    patient_identifier_type_id as source_key,
    name as target_value
from {{ source('openmrs', 'patient_identifier_type') }}
