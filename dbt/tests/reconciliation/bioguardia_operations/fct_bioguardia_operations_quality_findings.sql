{# Staged findings of the export version in force, read from the export-days
   mart (the landed version of each date), not from the findings macro. #}
{%- set staged = source('gold_staging', 'quarantine_findings') -%}
{%- set in_force = "exists (select 1 from " ~ ref('mart_bioguardia_export_days') ~ " e where e.drop_landed and e.source_id = q.source_id and cast(e.export_date as varchar) = regexp_extract(q.quarantine_object_key, '/dt=([^/]+)/', 1) and cast(e.export_version as bigint) = cast(regexp_extract(q.quarantine_object_key, '-v([0-9]+)/', 1) as bigint))" -%}
{%- set findings = ref('fct_bioguardia_operations_quality_findings') -%}
{%- set notices = source('silver', 'bioguardia_ops__infraction_notices') -%}
{%- set incidents = source('silver', 'bioguardia_ops__incidents') -%}
{{ scalars_differ(
  'bioguardia_operations_contract_violation',
  "select count(*) from " ~ findings ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ staged ~ " q where q.source_id = 'bioguardia_ops' and q.dataset in ('patrol_track_points', 'patrols', 'deforestation_alerts', 'incidents', 'infraction_notices') and " ~ in_force
) }}
union all
{{ scalars_differ(
  'alert_incident_unknown',
  "select count(*) from " ~ findings ~ " where reason = 'incident_unknown' and source_dataset = 'bioguardia_ops.deforestation_alerts'",
  "select count(*) from " ~ source('silver', 'bioguardia_ops__deforestation_alerts') ~ " a left join " ~ incidents ~ " i on i.incident_id = a.linked_incident_id where a.linked_incident_id is not null and i.incident_id is null"
) }}
union all
{{ scalars_differ(
  'notice_incident_unknown',
  "select count(*) from " ~ findings ~ " where reason = 'incident_unknown' and source_dataset = 'bioguardia_ops.infraction_notices'",
  "select count(*) from " ~ notices ~ " n where not exists (select 1 from " ~ incidents ~ " i where i.incident_id = n.incident_id)"
) }}
union all
{{ scalars_differ(
  'duration_negative',
  "select count(*) from " ~ findings ~ " where reason = 'duration_negative'",
  "select count_if(days_to_validation < 0) + count_if(hours_validation_to_incident < 0) + count_if(days_incident_to_notice < 0) + count_if(days_to_notice < 0) from " ~ ref('mart_bioguardia_alert_response')
) }}
union all
{{ scalars_differ(
  'patrol_unknown',
  "select count(*) from " ~ findings ~ " where reason = 'patrol_unknown'",
  "select count(*) from " ~ ref('mart_bioguardia_patrol_coverage') ~ " where zone_id = 'unknown'"
) }}
union all
{{ scalars_differ(
  'operations_event_time_unparsed',
  "select count(*) from " ~ findings ~ " where reason = 'event_time_unparsed'",
  "select (select count(*) from " ~ source('silver', 'bioguardia_ops__patrol_track_points') ~ " where _event_day is null) + (select count(*) from " ~ incidents ~ " where _event_day is null) + (select count(*) from " ~ notices ~ " where _event_day is null)"
) }}
