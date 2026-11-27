-- grid of ~2 km cells, every infra point is put in its own cell and the 8 around it
-- so a simple join on the cell finds everything closer than ~2 km
select
    p.infra_id,
    p.lat,
    p.lon,
    floor(p.lat * 50)::int + dy as cell_y,
    floor(p.lon * 25)::int + dx as cell_x
from {{ ref('stg_infra_points') }} as p
cross join range(-1, 2) as a(dy)
cross join range(-1, 2) as b(dx)
