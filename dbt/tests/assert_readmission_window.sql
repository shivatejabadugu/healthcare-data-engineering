-- Every flagged readmission sits inside the 1-30 day CMS-style window.
select * from {{ ref('mart_readmissions') }}
where days_since_discharge not between 1 and 30
