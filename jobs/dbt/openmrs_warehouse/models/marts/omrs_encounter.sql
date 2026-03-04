-- Final encounter table combining encounter data with lookups and provider info
-- Replicates the Kettle import-into-omrs-encounter.ktr transformation
-- Depends on omrs_encounter_provider being loaded first
with encounters as (
    select * from {{ ref('stg_openmrs__encounter') }}
),

-- Get one provider per encounter (arbitrary selection via min encounter_provider_id)
-- Mirrors the original Kettle behavior of grouping by encounter_uuid
encounter_providers as (
    select ep.*
    from {{ ref('omrs_encounter_provider') }} ep
    inner join (
        select encounter_uuid, min(encounter_provider_id) as min_ep_id
        from {{ ref('omrs_encounter_provider') }}
        group by encounter_uuid
    ) ep_first on ep.encounter_provider_id = ep_first.min_ep_id
),

encounter_type_lookup as (
    select * from {{ ref('lookup_encounter_type') }}
),

form_lookup as (
    select * from {{ ref('lookup_form') }}
),

location_lookup as (
    select * from {{ ref('lookup_location') }}
),

user_lookup as (
    select * from {{ ref('lookup_user') }}
)

select
    e.encounter_id,
    e.uuid,
    e.patient_id,
    et.target_value as encounter_type,
    f.target_value as form,
    loc.target_value as location,
    e.encounter_date,
    e.encounter_time,
    ep.provider,
    ep.provider_role,
    e.visit_id,
    e.age_years_at_encounter,
    e.age_months_at_encounter,
    e.date_created,
    u.target_value as created_by
from encounters e
left join encounter_providers ep on e.uuid = ep.encounter_uuid
left join encounter_type_lookup et on e.encounter_type_id = et.source_key
left join form_lookup f on e.form_id = f.source_key
left join location_lookup loc on e.location_id = loc.source_key
left join user_lookup u on e.creator = u.source_key
