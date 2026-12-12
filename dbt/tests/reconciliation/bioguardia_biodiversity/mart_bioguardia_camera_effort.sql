{{ scalars_differ(
  'camera_effort_images',
  "select coalesce(sum(image_count), 0) from " ~ ref('mart_bioguardia_camera_effort'),
  "select count(*) from " ~ source('silver', 'bioguardia_ops__camera_trap_images') ~ " where not is_human and _event_day is not null"
) }}
union all
{{ scalars_differ(
  'camera_effort_camera_days',
  "select coalesce(sum(camera_days_active), 0) from " ~ ref('mart_bioguardia_camera_effort'),
  "select count(distinct cast(_event_day as varchar) || '|' || device_id) from " ~ source('silver', 'bioguardia_ops__camera_trap_images') ~ " where not is_human and _event_day is not null"
) }}
