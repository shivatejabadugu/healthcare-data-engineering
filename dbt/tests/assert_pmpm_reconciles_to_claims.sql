-- PMPM total cost must reconcile to conformed claim facts, to the cent.
select
    (select coalesce(sum(total_cost), 0) from {{ ref('mart_pmpm') }}) as mart_total,
    (select coalesce(sum(total), 0) from {{ ref('stg_fact_claim') }}) as claim_total
where abs(
    (select coalesce(sum(total_cost), 0) from {{ ref('mart_pmpm') }})
  - (select coalesce(sum(total), 0) from {{ ref('stg_fact_claim') }})
) > 0.005
