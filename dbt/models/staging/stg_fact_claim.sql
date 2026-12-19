-- Thin staging view over silver: rename/contract only, no business logic.
select claim_id, patient_id, encounter_id, service_month, total
from {{ source('silver', 'fact_claim') }}
