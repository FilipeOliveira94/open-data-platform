{{ gold_incremental_table_config(
    'bioguardia_biodiversity', 'mart_bioguardia_camera_effort',
    ['zone_id', 'week_start'], 'week_start', 'week'
) }}
-- depends_on: {{ ref('gold_pending_changes') }}

-- Camera-trap effort per zone and week: the camera-days with at least one
-- image (blank and timelapse included, images with people excluded). It is
-- the occupancy denominator; summing it over weeks gives the effort of any
-- longer period. days_landed counts the ops drops landed in the week.
with images as (
  select _event_day as event_day, device_id, is_blank
  from {{ source('silver', 'bioguardia_ops__camera_trap_images') }}
  where {{ gold_day_predicate('_event_day') }}
    and not is_human
),

devices as (
  select device_id, zone_id
  from {{ source('silver', 'bioguardia_ops__devices') }}
),

landed as (
  select {{ bioguardia_week('export_date') }} as week_start, count(*) as days_landed
  from {{ ref('mart_bioguardia_export_days') }}
  where source_id = 'bioguardia_ops' and drop_landed
  group by 1
),

effort as (
  select
    coalesce(d.zone_id, 'unknown') as zone_id,
    {{ bioguardia_week('i.event_day') }} as week_start,
    count(distinct cast(i.event_day as varchar) || '|' || i.device_id) as camera_days_active,
    count(distinct i.device_id) as cameras_active,
    count(*) as image_count,
    count_if(i.is_blank) as blank_image_count
  from images as i
  left join devices as d
    on d.device_id = i.device_id
  group by 1, 2
)

select
  e.zone_id,
  e.week_start,
  e.camera_days_active,
  e.cameras_active,
  e.image_count,
  e.blank_image_count,
  coalesce(l.days_landed, 0) as days_landed
from effort as e
left join landed as l
  on l.week_start = e.week_start
