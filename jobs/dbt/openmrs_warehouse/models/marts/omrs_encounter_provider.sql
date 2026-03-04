-- Final encounter provider table with provider name lookup
-- Replicates the Kettle import-into-omrs-encounter-provider.ktr transformation
with encounter_providers as (
    select * from {{ ref('stg_openmrs__encounter_provider') }}
),

provider_name_lookup as (
    select * from {{ ref('lookup_provider_name') }}
)

select
    ep.encounter_provider_id,
    ep.uuid,
    ep.encounter_id,
    ep.encounter_uuid,
    pn.provider_name as provider,
    ep.provider_role
from encounter_providers ep
left join provider_name_lookup pn on ep.provider_uuid = pn.uuid
