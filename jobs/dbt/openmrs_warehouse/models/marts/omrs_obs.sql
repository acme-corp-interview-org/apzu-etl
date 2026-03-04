-- Final obs table with lookup enrichment
-- Replicates the Kettle import-into-omrs-obs.ktr transformation
with observations as (
    select * from {{ ref('stg_openmrs__obs') }}
),

concept_lookup as (
    select * from {{ ref('lookup_concept') }}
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

drug_lookup as (
    select * from {{ ref('lookup_drug') }}
)

select
    o.obs_id,
    o.uuid,
    o.patient_id,
    o.encounter_id,
    o.obs_date,
    o.obs_time,
    o.age_years_at_obs,
    o.age_months_at_obs,
    et.target_value as encounter_type,
    f.target_value as form,
    loc.target_value as location,
    c.target_value as concept,
    coalesce(vc.target_value, vd.target_value) as value_coded,
    o.value_date,
    o.value_numeric,
    o.value_text,
    o.comments,
    o.obs_group_id,
    o.date_created
from observations o
left join concept_lookup c on o.concept_id = c.source_key
left join concept_lookup vc on o.value_coded_id = vc.source_key
left join drug_lookup vd on o.value_drug_id = vd.source_key
left join encounter_type_lookup et on o.encounter_type_id = et.source_key
left join form_lookup f on o.form_id = f.source_key
left join location_lookup loc on o.location_id = loc.source_key
where o.is_obs_group = 0
