select * from {{ ref('int_positions_enriched') }}
where dist_m < 0
