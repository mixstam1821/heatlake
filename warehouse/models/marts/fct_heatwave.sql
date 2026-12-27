-- One row per heatwave.
select
    heatwave_id,
    station_id,
    season,
    min(observed_on) as started_on,
    max(observed_on) as ended_on,
    count(*) as duration_days,
    max(tmax) as peak_tmax,
    avg(tmax - tmax_p90) as mean_excess,
    -- Degree-days above the threshold: length and strength in a single number.
    sum(tmax - tmax_p90) as severity
from {{ ref('stg_daily_heat') }}
where heatwave_id is not null
group by heatwave_id, station_id, season
