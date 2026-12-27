-- The length must equal the calendar span, otherwise Spark joined two runs across a gap.
select *
from {{ ref('fct_heatwave') }}
where duration_days < 3
    or duration_days <> {{ datediff('started_on', 'ended_on', 'day') }} + 1
    or severity <= 0
