-- Final patient table combining patient demographics, address, attributes, name, and identifier
-- Replicates the Kettle import-into-omrs-patient.ktr transformation
with patients as (
    select * from {{ ref('stg_openmrs__patient') }}
),

person_names as (
    select * from {{ ref('lookup_person_name') }}
),

addresses as (
    select * from {{ ref('stg_openmrs__person_address') }}
),

-- Pivot person attributes to get phone_number, health_center, mothers_name, fathers_name
attributes as (
    select
        person_uuid,
        max(case when name = 'Telephone Number' then value end) as phone_number,
        max(case when name = 'Health Center' then cast(value as signed) end) as health_center_id,
        max(case when name = 'Mother\'s Name' or name = 'Mother\'s name' then value end) as mothers_name,
        max(case when name = 'Father\'s Name' or name = 'Father\'s name' then value end) as fathers_name
    from {{ ref('stg_openmrs__person_attributes') }}
    group by person_uuid
),

preferred_ids as (
    select * from {{ ref('stg_openmrs__preferred_identifier') }}
),

cause_of_death_lookup as (
    select * from {{ ref('lookup_concept') }}
),

location_lookup as (
    select * from {{ ref('lookup_location') }}
)

select
    p.patient_id,
    p.patient_uuid,
    pid.identifier,
    pn.first_name,
    pn.middle_name,
    pn.last_name,
    p.gender,
    p.birthdate,
    p.birthdate_estimated,
    attr.phone_number,
    addr.country,
    addr.state_province,
    addr.county_district,
    addr.city_village,
    addr.postal_code,
    addr.address1,
    addr.address2,
    addr.address3,
    addr.address4,
    addr.address5,
    addr.address6,
    addr.latitude,
    addr.longitude,
    p.dead,
    p.death_date,
    p.age_years_at_death,
    p.age_months_at_death,
    cod.target_value as cause_of_death,
    attr.mothers_name,
    attr.fathers_name,
    loc.target_value as health_center,
    p.date_created
from patients p
left join person_names pn on p.patient_uuid = pn.uuid
left join preferred_ids pid on p.patient_uuid = pid.patient_uuid
left join addresses addr on p.patient_uuid = addr.patient_uuid
left join attributes attr on p.patient_uuid = attr.person_uuid
left join cause_of_death_lookup cod on p.cause_of_death_id = cod.source_key
left join location_lookup loc on attr.health_center_id = loc.source_key
