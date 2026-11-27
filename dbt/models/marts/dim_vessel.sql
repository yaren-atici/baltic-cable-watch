with seen as (
    select mmsi, min(ts) as first_seen, max(ts) as last_seen, count(*) as positions
    from {{ ref('stg_positions') }}
    group by mmsi
)

select
    s.mmsi,
    coalesce(v.name, 'unknown') as name,
    v.imo,
    v.call_sign,
    v.ship_type,
    {{ ship_type_group('v.ship_type') }} as ship_type_group,
    v.length_m,
    v.draught_m,
    v.destination,
    coalesce(m.country, 'unknown') as flag_country,
    s.first_seen,
    s.last_seen,
    s.positions
from seen as s
left join {{ ref('stg_vessels') }} as v on s.mmsi = v.mmsi
left join {{ ref('mid_countries') }} as m on left(s.mmsi::varchar, 3)::int = m.mid
