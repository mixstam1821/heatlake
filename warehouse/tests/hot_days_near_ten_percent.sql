-- The threshold is a 90th percentile, so about 10% of all baseline days must exceed it.
-- A result far from that means the threshold calculation itself is wrong.
select avg(case when is_hot then 1.0 else 0.0 end) as share
from {{ ref('stg_daily_heat') }}
where season between {{ var('baseline_first') }} and {{ var('baseline_last') }}
    and tmax is not null
having avg(case when is_hot then 1.0 else 0.0 end) not between 0.05 and 0.15
