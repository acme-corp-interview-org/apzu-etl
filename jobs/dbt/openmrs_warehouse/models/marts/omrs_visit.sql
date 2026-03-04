-- Final visit table with lookup enrichment
-- Replicates the Kettle import-into-omrs-visit.ktr transformation
with visits as (
    select * from {{ ref('stg_openmrs__visit') }}
),

location_lookup as (
    select * from {{ ref('lookup_location') }}
),

visit_type_lookup as (
    select * from {{ ref('lookup_visit_type') }}
)

select
    v.visit_id,
    v.uuid,
    v.patient_id,
    vt.target_value as visit_type,
    loc.target_value as location,
    v.date_started,
    v.date_stopped,
    v.date_created
from visits v
left join location_lookup loc on v.location_id = loc.source_key
left join visit_type_lookup vt on v.visit_type_id = vt.source_key
