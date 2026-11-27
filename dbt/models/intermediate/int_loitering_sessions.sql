-- slow movement right next to a cable or pipeline (gaps and islands)
-- tugs, pilots and other work boats wait near ports all day, so they are left out
with work_boats as (
    select mmsi
    from {{ ref('stg_vessels') }}
    where ship_type in (31, 32, 33, 50, 51, 52, 53, 54, 55, 58)
),

flagged as (
    select
        p.*,
        coalesce(p.sog < {{ var('loiter_max_speed_kn') }}
            and p.dist_m < {{ var('loiter_max_dist_m') }}
            and not p.near_port
            and coalesce(p.nav_status, -1) <> 5  -- 5 = moored
            and w.mmsi is null, false) as is_flagged
    from {{ ref('int_positions_enriched') }} as p
    left join work_boats as w on p.mmsi = w.mmsi
),

marked as (
    select
        *,
        -- a new session starts when the flag changes or after a long silence
        case
            when is_flagged <> coalesce(lag(is_flagged) over w, not is_flagged) then 1
            when gap_min > 15 then 1
            else 0
        end as is_new_session
    from flagged
    window w as (partition by mmsi order by ts)
),

sessions as (
    select
        *,
        sum(is_new_session) over (partition by mmsi order by ts) as session_id
    from marked
)

select
    mmsi,
    min(ts) as started_at,
    max(ts) as ended_at,
    date_diff('second', min(ts), max(ts)) / 60.0 as duration_min,
    avg(lat) as lat,
    avg(lon) as lon,
    arg_min(infra_id, dist_m) as infra_id,
    min(dist_m) as min_dist_m,
    avg(sog) as speed_kn
from sessions
where is_flagged
group by mmsi, session_id
having date_diff('second', min(ts), max(ts)) / 60.0 >= {{ var('loiter_min_minutes') }}
