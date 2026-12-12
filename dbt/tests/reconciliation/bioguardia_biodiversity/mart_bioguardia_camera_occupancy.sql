{{ scalars_differ(
  'camera_occupancy_detected_days',
  "select coalesce(sum(camera_days_detected), 0) from " ~ ref('mart_bioguardia_camera_occupancy'),
  "select count(*) from (select distinct i._event_day, i.device_id, camera_detection.species_id from " ~ source('silver', 'bioguardia_ops__camera_trap_images') ~ " as i cross join " ~ bioguardia_camera_detections('i.detections') ~ " where not i.is_human and i._event_day is not null and i.device_id is not null and camera_detection.label = 'animal' and camera_detection.species_id is not null) d"
) }}
union all
{{ scalars_differ(
  'camera_occupancy_denominator',
  "select count(*) from " ~ ref('mart_bioguardia_camera_occupancy') ~ " o where not exists (select 1 from " ~ ref('mart_bioguardia_camera_effort') ~ " e where e.zone_id = o.zone_id and e.week_start = o.week_start and e.camera_days_active = o.camera_days_active)",
  "select 0"
) }}
