{# Wildfire findings against their sources (ODP-102). The staged violations of
   the version in force are read from the calendar, not from the macro the
   model uses. #}
{%- set findings = ref('fct_bioguardia_wildfire_quality_findings') %}
{%- set days = ref('gold_bioguardia_export_days') %}
{%- set staged = source('gold_staging', 'quarantine_findings') %}
{%- set in_force = "exists (select 1 from " ~ days ~ " e where e.drop_landed and e.source_id = q.source_id and cast(e.export_date as varchar) = regexp_extract(q.quarantine_object_key, '/dt=([^/]+)/', 1) and cast(e.export_version as bigint) = cast(regexp_extract(q.quarantine_object_key, '-v([0-9]+)/', 1) as bigint))" %}
{{ scalars_differ(
  'bioguardia_wildfire_contract_violation',
  "select count(*) from " ~ findings ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ staged ~ " q where q.source_id = 'bioguardia_ops' and q.dataset = 'fire_hotspots' and " ~ in_force
) }}
union all
{{ scalars_differ(
  'wildfire_event_time_unparsed',
  "select count(*) from " ~ findings ~ " where reason = 'event_time_unparsed'",
  bioguardia_unreported_event_times([('fire_hotspots', 'detected_at')])
) }}
union all
{{ scalars_differ(
  'wildfire_fire_signal_without_zone',
  "select count(*) from " ~ findings ~ " where reason = 'fire_signal_without_zone'",
  "select count(*) from " ~ source('silver', 'bioguardia_ops__incidents') ~ " i where i.incident_type = 'wildfire' and i.zone_id is null and i._event_day in (select export_date from " ~ days ~ " where source_id = 'bioguardia_ops')"
) }}
