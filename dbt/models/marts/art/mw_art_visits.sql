{{
    config(
        materialized='table',
        tags=['marts', 'art', 'visits']
    )
}}

/*
    Mart model for mw_art_visits table.
    This replaces the Pentaho transformation import-into-mw-art-visits.ktr
    
    Pattern: Visit tracking for ART program
    - Aggregates visit data for ART patients
    - Tracks visit dates and locations
    
    Source: stg_openmrs__encounters
    Target: mw_art_visits warehouse table
*/

with encounters as (
    select * from {{ ref('stg_openmrs__encounters') }}
    where encounter_type in ('ART_INITIAL', 'ART_FOLLOWUP')
),

final as (
    select
        row_number() over (order by patient_id, visit_date) as art_visit_id,
        patient_id,
        visit_date,
        location,
        encounter_type as visit_type
    from encounters
)

select * from final
