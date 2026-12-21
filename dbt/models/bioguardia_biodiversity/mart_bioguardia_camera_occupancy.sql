{{ gold_incremental_table_config(
    'bioguardia_biodiversity', 'mart_bioguardia_camera_occupancy',
    ['zone_id', 'week_start', 'species_id'], 'week_start', 'week'
) }}
-- depends_on: {{ ref('gold_pending_changes') }}

-- Naive camera-trap occupancy per zone, week and species: the share of the
-- zone-week's active camera-days (mart_bioguardia_camera_effort) on which
-- the species was found. Over a longer period, sum both counts first:
-- detected camera-days / active camera-days of the weeks in it.
-- An image without a device (a flagged contract violation) is no camera-day,
-- so it counts in effort's image counts but detects nothing here: every row
-- has 1 <= camera_days_detected <= camera_days_active, never 0/0 (ODP-166).
-- A camera-day takes the zone of the camera's Type 2 version at the end of
-- that local day (ODP-175), the same zone effort gives it.
with images as (
  select distinct i._event_day as event_day, i.device_id, camera_detection.species_id
  from {{ source('silver', 'bioguardia_ops__camera_trap_images') }} as i
  cross join {{ bioguardia_camera_detections('i.detections') }}
  where {{ gold_day_predicate('i._event_day') }}
    and i.device_id is not null
    and not i.is_human
    and camera_detection.label = 'animal'
    and camera_detection.species_id is not null
),

devices as (
  select device_id, zone_id, valid_from, valid_to
  from {{ source('silver_scd2', 'bioguardia_ops__devices_scd2') }}
),

detected as (
  select
    coalesce(d.zone_id, 'unknown') as zone_id,
    {{ bioguardia_week('x.event_day') }} as week_start,
    x.species_id,
    count(distinct cast(x.event_day as varchar) || '|' || x.device_id) as camera_days_detected
  from images as x
  cross join {{ bioguardia_devices_scd2_ready() }} as ready
  left join devices as d
    on {{ bioguardia_device_as_of('d', 'x', 'event_day') }}
  where ready.ok
  group by 1, 2, 3
),

effort as (
  select zone_id, week_start, camera_days_active
  from {{ ref('mart_bioguardia_camera_effort') }}
  where {{ gold_period_predicate('week_start') }}
)

select
  x.zone_id,
  x.week_start,
  x.species_id,
  x.camera_days_detected,
  e.camera_days_active,
  cast(x.camera_days_detected as double) / cast(e.camera_days_active as double) as naive_occupancy
from detected as x
inner join effort as e
  on e.zone_id = x.zone_id
  and e.week_start = x.week_start
