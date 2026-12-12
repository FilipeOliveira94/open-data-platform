{# Zone-free totals: every device maps to one zone (or unknown) when a week is
   built, so totals over zones equal Silver exactly. Only species segments and
   images without people count (Gold boundary); a row with no event day is a
   finding, not a mart row. #}
{{ scalars_differ(
  'species_activity_acoustic',
  "select coalesce(sum(detection_count), 0) from " ~ ref('mart_bioguardia_species_activity') ~ " where method = 'acoustic'",
  "select count(*) from " ~ source('silver', 'bioguardia_ops__acoustic_detections') ~ " where sound_class = 'species' and species_id is not null and _event_day is not null"
) }}
union all
{{ scalars_differ(
  'species_activity_camera_individuals',
  "select coalesce(sum(individual_count), 0) from " ~ ref('mart_bioguardia_species_activity') ~ " where method = 'camera_trap'",
  "select coalesce(sum(camera_detection.individuals), 0) from " ~ source('silver', 'bioguardia_ops__camera_trap_images') ~ " as i cross join " ~ bioguardia_camera_detections('i.detections') ~ " where not i.is_human and i._event_day is not null and camera_detection.label = 'animal' and camera_detection.species_id is not null"
) }}
