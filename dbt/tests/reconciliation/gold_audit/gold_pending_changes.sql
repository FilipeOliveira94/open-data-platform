{# After a build, every changed day of a driver is applied by each model that
   drives on it: the applied log covers changed_days per (model, driver), so
   one model's log row never hides another model's unapplied day. A row the
   log lacks is a change Gold has not applied. #}
{{ scalars_differ(
  'gold_changes_unapplied',
  "with d as (" ~ gold_drivers_sql() ~ ") select count(*) from " ~ source('silver_audit', 'changed_days') ~ " c join d on d.source_id = c.source_id and d.dataset = c.dataset where not exists (select 1 from " ~ source('gold_audit', 'gold_applied_changes') ~ " a where a.model_name = d.model_name and a.run_label = c.run_label and a.source_id = c.source_id and a.dataset = c.dataset and a.scope = c.scope and a.event_day is not distinct from c.event_day)",
  "select 0"
) }}
