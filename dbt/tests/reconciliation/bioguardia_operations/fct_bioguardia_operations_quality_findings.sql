{# Staged findings whose drop has no later version of the same date. #}
{%- set staged = source('gold_staging', 'quarantine_findings') -%}
{%- set not_superseded = "not exists (select 1 from " ~ staged ~ " n where n.source_id = q.source_id and n.dataset = q.dataset and regexp_extract(n.quarantine_object_key, '/dt=([^/]+)/', 1) = regexp_extract(q.quarantine_object_key, '/dt=([^/]+)/', 1) and cast(regexp_extract(n.quarantine_object_key, '-v([0-9]+)/', 1) as integer) > cast(regexp_extract(q.quarantine_object_key, '-v([0-9]+)/', 1) as integer))" -%}
{{ scalars_differ(
  'bioguardia_operations_contract_violation',
  "select count(*) from " ~ ref('fct_bioguardia_operations_quality_findings') ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ staged ~ " q where q.source_id = 'bioguardia_ops' and q.dataset in ('patrol_track_points', 'patrols') and " ~ not_superseded
) }}
union all
{{ scalars_differ(
  'patrol_unknown',
  "select count(*) from " ~ ref('fct_bioguardia_operations_quality_findings') ~ " where reason = 'patrol_unknown'",
  "select count(*) from " ~ ref('mart_bioguardia_patrol_coverage') ~ " where zone_id = 'unknown'"
) }}
union all
{{ scalars_differ(
  'operations_event_time_unparsed',
  "select count(*) from " ~ ref('fct_bioguardia_operations_quality_findings') ~ " where reason = 'event_time_unparsed'",
  "select count(*) from " ~ source('silver', 'bioguardia_ops__patrol_track_points') ~ " where _event_day is null"
) }}
