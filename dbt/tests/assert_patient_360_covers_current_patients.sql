-- Patient 360 has exactly the current-patient population: no missing
-- current patient, no historical SCD2 version leaking in.
select patient_id from {{ ref('stg_dim_patient') }} where is_current
except
select patient_id from {{ ref('mart_patient_360') }}
union all
select patient_id from {{ ref('mart_patient_360') }}
except
select patient_id from {{ ref('stg_dim_patient') }} where is_current
