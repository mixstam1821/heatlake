-- Season averages per country, plus one series for the whole region.
-- Averages are taken over each station's difference from its own baseline. Averaging the raw
-- counts would create false jumps whenever a hot or cool station joins or leaves the network.
with complete as (

    select
        f.station_id,
        f.season,
        d.country_name,
        cast(f.heatwave_days as double) as heatwave_days
    from {{ ref('fct_station_season') }} as f
    inner join {{ ref('dim_station') }} as d on f.station_id = d.station_id
    where f.is_complete and f.season >= {{ var('baseline_first') }}

),

baseline as (

    select
        station_id,
        avg(heatwave_days) as normal_days
    from complete
    where season <= {{ var('baseline_last') }}
    group by station_id

),

anomalies as (

    select
        c.country_name,
        c.season,
        c.heatwave_days,
        c.heatwave_days - b.normal_days as anomaly
    from complete as c
    inner join baseline as b on c.station_id = b.station_id

)

select
    country_name as area,
    season,
    count(*) as stations,
    avg(heatwave_days) as mean_heatwave_days,
    avg(anomaly) as heatwave_days_anomaly
from anomalies
group by country_name, season

union all

select
    'All countries' as area,
    season,
    count(*) as stations,
    avg(heatwave_days) as mean_heatwave_days,
    avg(anomaly) as heatwave_days_anomaly
from anomalies
group by season
