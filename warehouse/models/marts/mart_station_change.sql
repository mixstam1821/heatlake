-- The last 10 seasons against the baseline, per station.
with complete as (

    select * from {{ ref('fct_station_season') }} where is_complete

),

bounds as (

    select max(season) - 9 as recent_first, max(season) as recent_last from complete

),

periods as (

    select
        c.station_id,
        avg(case when c.season <= {{ var('baseline_last') }}
            then cast(c.heatwave_days as double) end) as baseline_heatwave_days,
        avg(case when c.season >= b.recent_first
            then cast(c.heatwave_days as double) end) as recent_heatwave_days,
        avg(case when c.season <= {{ var('baseline_last') }}
            then cast(c.tropical_nights as double) end) as baseline_tropical_nights,
        avg(case when c.season >= b.recent_first
            then cast(c.tropical_nights as double) end) as recent_tropical_nights,
        sum(case when c.season >= b.recent_first then 1 else 0 end) as recent_seasons,
        10 * regr_slope(cast(c.heatwave_days as double), cast(c.season as double))
            as trend_per_decade,
        max(b.recent_first) as recent_first,
        max(b.recent_last) as recent_last
    from complete as c
    cross join bounds as b
    where c.season >= {{ var('baseline_first') }}
    group by c.station_id

)

select
    p.station_id,
    d.station_name,
    d.country_name,
    d.latitude,
    d.longitude,
    d.elevation_m,
    p.baseline_heatwave_days,
    p.recent_heatwave_days,
    p.recent_heatwave_days - p.baseline_heatwave_days as change_heatwave_days,
    p.baseline_tropical_nights,
    p.recent_tropical_nights,
    p.trend_per_decade,
    p.recent_seasons,
    p.recent_first,
    p.recent_last
from periods as p
inner join {{ ref('dim_station') }} as d on p.station_id = d.station_id
-- A "recent" average needs at least half of the decade.
where p.recent_seasons >= {{ var('min_recent_seasons') }}
