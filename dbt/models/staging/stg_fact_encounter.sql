-- Thin staging view over silver: rename/contract only, no business logic.
select encounter_id, patient_id, encounter_class, start_date, end_date, reason
from {{ source('silver', 'fact_encounter') }}
