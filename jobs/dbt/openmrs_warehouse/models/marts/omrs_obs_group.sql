-- Final obs group table with lookup enrichment
-- Replicates the Kettle import-into-omrs-obs-group.ktr (also part of import-into-omrs-obs.ktr)
with obs_groups as (
    select * from {{ ref('stg_openmrs__obs_group') }}
),

concept_lookup as (
    select * from {{ ref('lookup_concept') }}
),

encounter_type_lookup as (
    select * from {{ ref('lookup_encounter_type') }}
),

location_lookup as (
    select * from {{ ref('lookup_location') }}
)

select
    og.obs_group_id,
    og.uuid,
    og.patient_id,
    og.encounter_id,
    og.obs_group_date,
    og.obs_group_time,
    et.target_value as encounter_type,
    loc.target_value as location,
    c.target_value as concept,
    og.date_created
from obs_groups og
left join concept_lookup c on og.concept_id = c.source_key
left join encounter_type_lookup et on og.encounter_type_id = et.source_key
left join location_lookup loc on og.location_id = loc.source_key
