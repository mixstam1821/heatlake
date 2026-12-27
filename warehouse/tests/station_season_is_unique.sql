select station_id, season
from {{ ref('fct_station_season') }}
group by station_id, season
having count(*) > 1
