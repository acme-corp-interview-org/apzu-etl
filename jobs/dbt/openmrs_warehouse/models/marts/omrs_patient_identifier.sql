-- Final patient identifier table with lookup enrichment
-- Replicates the Kettle import-into-omrs-patient-identifier.ktr transformation
with identifiers as (
    select * from {{ ref('stg_openmrs__patient_identifier') }}
),

identifier_type_lookup as (
    select * from {{ ref('lookup_identifier_type') }}
),

location_lookup as (
    select * from {{ ref('lookup_location') }}
)

select
    i.patient_identifier_id,
    i.uuid,
    i.patient_id,
    it.target_value as type,
    i.identifier,
    loc.target_value as location,
    i.date_created
from identifiers i
left join identifier_type_lookup it on i.identifier_type = it.source_key
left join location_lookup loc on i.location_id = loc.source_key
