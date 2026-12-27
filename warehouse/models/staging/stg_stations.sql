select
    s.station_id,
    s.station_name,
    s.country_code,
    coalesce(c.country_name, s.country_code) as country_name,
    s.latitude,
    s.longitude,
    s.elevation_m
from {{ source('silver', 'stations') }} as s
left join {{ ref('countries') }} as c on s.country_code = c.country_code
