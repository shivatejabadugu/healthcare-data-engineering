-- 30-day readmissions: inpatient admission 1-30 days after the most
-- recent prior inpatient discharge for the same patient. Same-day
-- returns are transfers; AMB/EMER never open or close a window.
-- Mirrors healthcare_de.gold.readmissions.
with inpatient as (
    select * from {{ ref('stg_fact_encounter') }} where encounter_class = 'IMP'
),
candidates as (
    select
        cur.patient_id,
        prior.encounter_id as index_encounter_id,
        cur.encounter_id as readmission_encounter_id,
        prior.end_date as index_discharge_date,
        cur.start_date as readmission_date,
        {{ date_diff_days('prior.end_date', 'cur.start_date') }} as days_since_discharge,
        row_number() over (
            partition by cur.encounter_id
            order by prior.end_date desc, prior.encounter_id desc
        ) as rn
    from inpatient cur
    join inpatient prior
      on prior.patient_id = cur.patient_id
     and prior.encounter_id <> cur.encounter_id
     and prior.end_date < cur.start_date
)
select patient_id, index_encounter_id, readmission_encounter_id,
       index_discharge_date, readmission_date, days_since_discharge
from candidates
where rn = 1 and days_since_discharge between 1 and 30
