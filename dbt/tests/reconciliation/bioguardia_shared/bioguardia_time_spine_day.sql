-- One day from 2015-01-01 through 2035-12-31 (ODP-140), each once.
with expected as (
  select cast(d as date) as date_day
  from unnest(sequence(date '2015-01-01', date '2035-12-31', interval '1' day)) as t (d)
)
select
  'bioguardia_time_spine_day' as check_name,
  cast(coalesce(e.date_day, g.date_day) as varchar) as key_value,
  case when g.date_day is null then 'missing' else 'extra' end as side
from expected as e
full outer join {{ ref('bioguardia_time_spine_day') }} as g
  on g.date_day = e.date_day
where e.date_day is null
   or g.date_day is null

union all

select 'bioguardia_time_spine_day_duplicate', cast(date_day as varchar), 'duplicate'
from {{ ref('bioguardia_time_spine_day') }}
group by 2
having count(*) > 1
