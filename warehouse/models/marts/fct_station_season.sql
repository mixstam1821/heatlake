-- One row per station and season. Days are counted, so a season with many gaps would look
-- cooler than it was: is_complete marks the seasons that are safe to compare.
with seasons as (

    select
        station_id,
        season,
        count(tmax) as tmax_days,
        count(tmin) as tmin_days,
        avg(tmax) as mean_tmax,
        max(tmax) as max_tmax,
        sum(case when is_hot then 1 else 0 end) as hot_days,
        sum(case when tmax >= 35 then 1 else 0 end) as days_over_35,
        sum(case when tmin >= 20 then 1 else 0 end) as tropical_nights,
        count(heatwave_id) as heatwave_days
    from {{ ref('stg_daily_heat') }}
    group by station_id, season

),

heatwaves as (

    select
        station_id,
        season,
        count(*) as heatwaves,
        max(duration_days) as longest_heatwave
    from {{ ref('fct_heatwave') }}
    group by station_id, season

)

select
    s.station_id,
    s.season,
    s.tmax_days,
    s.tmax_days >= {{ var('min_season_days') }} as is_complete,
    s.mean_tmax,
    s.max_tmax,
    s.hot_days,
    s.days_over_35,
    case when s.tmin_days >= {{ var('min_season_days') }} then s.tropical_nights end
        as tropical_nights,
    s.heatwave_days,
    coalesce(h.heatwaves, 0) as heatwaves,
    coalesce(h.longest_heatwave, 0) as longest_heatwave
from seasons as s
left join heatwaves as h on s.station_id = h.station_id and s.season = h.season
