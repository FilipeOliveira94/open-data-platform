{{ gold_incremental_table_config(
    'bioguardia_operations', 'mart_bioguardia_patrol_coverage',
    ['zone_id', 'hour_start'], 'event_day', 'day'
) }}
-- depends_on: {{ ref('gold_pending_changes') }}

-- Patrol presence per zone and local hour (-03:00): patrols with a GPS fix in
-- the hour, the fixes, and patrol-minutes (one fix every 10 seconds). Fixes
-- count in their patrol's zone (patrols.zone_id, the zone it starts in;
-- zones have no polygons). No patrol, staff, sequence or coordinate leaves
-- this model (Gold boundary). A fix whose patrol is missing from patrols
-- counts under zone 'unknown'.
with fixes as (
  select
    _event_day as event_day,
    patrol_id,
    cast(date_trunc('hour', recorded_at at time zone '-03:00') as timestamp(6)) as hour_start
  from {{ source('silver', 'bioguardia_ops__patrol_track_points') }}
  where {{ gold_day_predicate('_event_day') }}
),

patrols as (
  select patrol_id, zone_id
  from {{ source('silver', 'bioguardia_ops__patrols') }}
)

select
  coalesce(p.zone_id, 'unknown') as zone_id,
  f.hour_start,
  f.event_day,
  count(distinct f.patrol_id) as patrol_count,
  count(*) as fix_count,
  cast(count(*) as double) / 6.0 as patrol_minutes
from fixes as f
left join patrols as p
  on p.patrol_id = f.patrol_id
group by 1, 2, 3
