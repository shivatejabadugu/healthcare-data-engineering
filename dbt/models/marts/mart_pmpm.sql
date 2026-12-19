-- PMPM: claim cost per member per month. Denominator is enrolled
-- members (current patients), not claimants, matching gold.pmpm.
-- Months with no claims are omitted, not emitted as misleading zeroes.
with members as (
    select count(*) as member_count
    from {{ ref('stg_dim_patient') }} where is_current
)
select
    c.service_month,
    count(*) as claim_count,
    sum(c.total) as total_cost,
    m.member_count as member_months,
    sum(c.total) / m.member_count as pmpm
from {{ ref('stg_fact_claim') }} c
cross join members m
where m.member_count > 0
group by c.service_month, m.member_count
