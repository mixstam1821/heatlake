select *
from {{ ref('fct_station_season') }}
where tmax_days > {{ var('season_days') }}
    or heatwave_days > hot_days
    or hot_days > tmax_days
