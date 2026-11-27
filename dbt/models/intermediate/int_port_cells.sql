-- same idea as int_infra_cells but three cells around, ports need a bigger radius
select
    p.port_id,
    p.lat,
    p.lon,
    floor(p.lat * 50)::int + dy as cell_y,
    floor(p.lon * 25)::int + dx as cell_x
from {{ ref('stg_ports') }} as p
cross join range(-3, 4) as a(dy)
cross join range(-3, 4) as b(dx)
