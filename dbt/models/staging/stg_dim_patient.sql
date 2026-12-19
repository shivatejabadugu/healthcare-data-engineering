-- Thin staging view over silver: rename/contract only, no business logic.
select patient_key, patient_id, given_name, family_name, birth_date, gender, is_current
from {{ source('silver', 'dim_patient') }}
