with segments as (
    select
        infra_id,
        {{ haversine_m('lat', 'lon', 'lead(lat) over w', 'lead(lon) over w') }} as segment_m
    from {{ ref('stg_infra_points') }}
    window w as (partition by infra_id order by seq)
)

select
    l.infra_id,
    l.name,
    l.kind,
    l.source,
    round(sum(s.segment_m) / 1000, 1) as length_km
from {{ ref('stg_infra_lines') }} as l
left join segments as s on l.infra_id = s.infra_id
group by l.infra_id, l.name, l.kind, l.source
