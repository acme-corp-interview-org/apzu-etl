-- Extracts all encounter-provider associations
select
    ep.encounter_provider_id,
    ep.uuid,
    e.encounter_id,
    e.uuid as encounter_uuid,
    pr.uuid as provider_uuid,
    er.name as provider_role
from {{ source('openmrs', 'encounter_provider') }} ep
inner join {{ source('openmrs', 'encounter') }} e on e.encounter_id = ep.encounter_id
left join {{ source('openmrs', 'provider') }} pr on pr.provider_id = ep.provider_id
left join {{ source('openmrs', 'encounter_role') }} er on er.encounter_role_id = ep.encounter_role_id
where ep.voided = 0
  and e.voided = 0
