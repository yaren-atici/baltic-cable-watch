-- how many vessels sent something per area (about 55 x 60 km) and 10 minutes
-- used to tell a real AIS gap from missing receiver coverage or our own downtime
select
    floor(lat * 2)::int as area_y,
    floor(lon)::int as area_x,
    time_bucket(interval '10 minutes', ts) as bucket,
    count(distinct mmsi) as vessels
from {{ ref('int_positions_enriched') }}
group by all
