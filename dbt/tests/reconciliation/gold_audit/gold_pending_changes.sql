{# After a build every changed day of a driver is applied by each model that
   drives on it: the log covers changed_days for those datasets. A row the
   log lacks is a change Gold has not applied. #}
{{ scalars_differ(
  'gold_changes_unapplied',
  "select count(*) from " ~ source('silver_audit', 'changed_days') ~ " c where (c.source_id, c.dataset) in (('bioguardia_ops', 'acoustic_detections'), ('bioguardia_ops', 'camera_trap_images'), ('bioguardia_ops', 'patrol_track_points')) and not exists (select 1 from " ~ source('gold_audit', 'gold_applied_changes') ~ " a where a.run_label = c.run_label and a.source_id = c.source_id and a.dataset = c.dataset and a.scope = c.scope and a.event_day is not distinct from c.event_day)",
  "select 0"
) }}
