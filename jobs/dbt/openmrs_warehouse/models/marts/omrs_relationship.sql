-- Final relationship table combining person_a and person_b relationships with name lookups
-- Replicates the Kettle import-into-omrs-relationship.ktr transformation
with person_names as (
    select
        uuid,
        concat_ws(' ', first_name, middle_name, last_name) as person_name
    from {{ ref('lookup_person_name') }}
),

relationships_a as (
    select
        ra.relationship_id,
        ra.uuid,
        ra.patient_id,
        ra.patient_role,
        ra.related_person_role,
        pn.person_name as related_person,
        ra.start_date,
        ra.end_date,
        ra.date_created
    from {{ ref('stg_openmrs__relationship_a') }} ra
    left join person_names pn on ra.related_person_uuid = pn.uuid
),

relationships_b as (
    select
        rb.relationship_id,
        rb.uuid,
        rb.patient_id,
        rb.patient_role,
        rb.related_person_role,
        pn.person_name as related_person,
        rb.start_date,
        rb.end_date,
        rb.date_created
    from {{ ref('stg_openmrs__relationship_b') }} rb
    left join person_names pn on rb.related_person_uuid = pn.uuid
)

select * from relationships_a
union all
select * from relationships_b
