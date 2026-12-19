-- Patient 360: one row per current patient with utilisation and cost
-- rolled up. Mirrors healthcare_de.gold.patient_360 exactly: facts for
-- patients absent from the dimension do not invent a patient row.
-- Each fact is pre-aggregated per patient before joining, so the
-- encounter x claim fan-out cannot inflate claim cost.
with patients as (
    select * from {{ ref('stg_dim_patient') }} where is_current
),
encounter_rollup as (
    select
        patient_id,
        count(*) as encounter_count,
        sum(case when encounter_class = 'IMP' then 1 else 0 end) as inpatient_count,
        count(distinct nullif(reason, '')) as distinct_conditions,
        max(start_date) as last_encounter_date
    from {{ ref('stg_fact_encounter') }}
    group by patient_id
),
claim_rollup as (
    select patient_id, count(*) as claim_count, sum(total) as total_claim_cost
    from {{ ref('stg_fact_claim') }}
    group by patient_id
)
select
    p.patient_key,
    p.patient_id,
    p.given_name,
    p.family_name,
    p.birth_date,
    p.gender,
    coalesce(e.encounter_count, 0) as encounter_count,
    coalesce(e.inpatient_count, 0) as inpatient_count,
    coalesce(e.distinct_conditions, 0) as distinct_conditions,
    e.last_encounter_date,
    coalesce(c.claim_count, 0) as claim_count,
    coalesce(c.total_claim_cost, 0) as total_claim_cost,
    case when coalesce(c.claim_count, 0) = 0 then 0
         else c.total_claim_cost / c.claim_count end as avg_claim_cost
from patients p
left join encounter_rollup e on e.patient_id = p.patient_id
left join claim_rollup c on c.patient_id = p.patient_id
