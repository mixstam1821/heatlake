select
    station_id,
    date as observed_on,
    season,
    tmax,
    tmin,
    tmax_p90,
    is_hot,
    heatwave_id
from {{ source('silver', 'daily_heat') }}
