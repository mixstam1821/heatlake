-- Only stations that have a baseline, so every row here can be joined to a result.
select s.*
from {{ ref('stg_stations') }} as s
where exists (
    select 1 from {{ ref('stg_daily_heat') }} as d where d.station_id = s.station_id
)
