-- Extracts all visits
select
    visit_id,
    uuid,
    location_id,
    visit_type_id,
    date(date_started) as date_started,
    date(date_stopped) as date_stopped,
    patient_id,
    date_created
from {{ source('openmrs', 'visit') }}
where voided = 0
order by uuid
