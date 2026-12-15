-- Every hour from 2015-01-01 00:00 through 2035-12-31 23:00 (ODP-140), each
-- once, on the hour.
with spine as (
  select hour_start from {{ ref('bioguardia_time_spine_hour') }}
)
select 'bioguardia_time_spine_hour_count' as check_name,
  cast(count(*) as varchar) as key_value, 'count' as side
from spine
having count(*) <> 24 * (date_diff('day', date '2015-01-01', date '2035-12-31') + 1)
   or count(distinct hour_start) <> count(*)
   or min(hour_start) <> timestamp '2015-01-01 00:00:00'
   or max(hour_start) <> timestamp '2035-12-31 23:00:00'

union all

select 'bioguardia_time_spine_hour_off_hour', cast(hour_start as varchar), 'off_hour'
from spine
where hour_start <> date_trunc('hour', hour_start)
