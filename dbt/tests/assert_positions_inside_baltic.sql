select * from {{ ref('stg_positions') }}
where not {{ in_baltic('lat', 'lon') }}
