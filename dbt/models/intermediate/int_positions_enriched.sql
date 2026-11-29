-- every position + distance to the nearest cable/pipeline + is it in a port + the previous message
with joined as (
    select
        p.mmsi,
        p.ts,
        p.lat,
        p.lon,
        p.sog,
        p.cog,
        p.nav_status,
        p.message_type,
        d.infra_id,
        d.dist_m,
        coalesce(d.near_port, false) as near_port
    from {{ ref('stg_positions') }} as p
    left join {{ ref('int_position_distances') }} as d on p.mmsi = d.mmsi and p.ts = d.ts
)

select
    *,
    lag(ts) over w as prev_ts,
    lag(lat) over w as prev_lat,
    lag(lon) over w as prev_lon,
    lag(sog) over w as prev_sog,
    lag(dist_m) over w as prev_dist_m,
    lag(infra_id) over w as prev_infra_id,
    lag(near_port) over w as prev_near_port,
    date_diff('second', lag(ts) over w, ts) / 60.0 as gap_min
from joined
window w as (partition by mmsi order by ts)
