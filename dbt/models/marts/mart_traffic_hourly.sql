select
    date_trunc('hour', ts) as hour,
    count(*) as positions,
    count(distinct mmsi) as vessels,
    count(distinct mmsi) filter (where dist_m < 1000) as vessels_near_infra
from {{ ref('int_positions_enriched') }}
group by 1
order by 1
