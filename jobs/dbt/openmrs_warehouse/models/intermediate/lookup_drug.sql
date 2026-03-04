-- Lookup table mapping drug_id to drug name
select
    d.drug_id as source_key,
    d.name as target_value
from {{ source('openmrs', 'drug') }} d
