-- vessel was moving and then sent nothing for a long time,
-- while other vessels in the same area kept sending
with gaps as (
    select
        mmsi,
        prev_ts as started_at,
        ts as ended_at,
        gap_min as duration_min,
        prev_lat as lat,
        prev_lon as lon,
        case when coalesce(prev_dist_m, 1e9) <= coalesce(dist_m, 1e9) then prev_infra_id else infra_id end as infra_id,
        least(prev_dist_m, dist_m) as min_dist_m,
        prev_sog as speed_kn,
        floor(prev_lat * 2)::int as area_y,
        floor(prev_lon)::int as area_x
    from {{ ref('int_positions_enriched') }}
    where gap_min >= {{ var('gap_min_minutes') }}
        and prev_sog >= 2
        and not prev_near_port
        and not near_port
        and not {{ in_exit_zone('prev_lat', 'prev_lon') }}
),

covered as (
    select
        g.mmsi,
        g.started_at,
        count(*) as covered_buckets
    from gaps as g
    inner join {{ ref('int_area_activity') }} as a
        on g.area_y = a.area_y
        and g.area_x = a.area_x
        and a.bucket >= g.started_at
        and a.bucket < g.ended_at - interval '10 minutes'
        and a.vessels >= {{ var('coverage_min_vessels') }}
    group by g.mmsi, g.started_at
)

select
    g.mmsi,
    g.started_at,
    g.ended_at,
    g.duration_min,
    g.lat,
    g.lon,
    g.infra_id,
    g.min_dist_m,
    g.speed_kn
from gaps as g
left join covered as c on g.mmsi = c.mmsi and g.started_at = c.started_at
-- full 10 minute buckets inside the gap
where coalesce(c.covered_buckets, 0) / greatest(floor(g.duration_min / 10) - 1, 1) >= {{ var('coverage_min_ratio') }}
