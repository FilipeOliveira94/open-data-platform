{# Staged findings whose drop has no later version of the same date. #}
{%- set staged = source('gold_staging', 'quarantine_findings') -%}
{%- set not_superseded = "not exists (select 1 from " ~ staged ~ " n where n.source_id = q.source_id and n.dataset = q.dataset and regexp_extract(n.quarantine_object_key, '/dt=([^/]+)/', 1) = regexp_extract(q.quarantine_object_key, '/dt=([^/]+)/', 1) and cast(regexp_extract(n.quarantine_object_key, '-v([0-9]+)/', 1) as integer) > cast(regexp_extract(q.quarantine_object_key, '-v([0-9]+)/', 1) as integer))" -%}
{{ scalars_differ(
  'bioguardia_biodiversity_contract_violation',
  "select count(*) from " ~ ref('fct_bioguardia_biodiversity_quality_findings') ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ staged ~ " q where q.source_id = 'bioguardia_ops' and q.dataset in ('acoustic_detections', 'camera_trap_images', 'devices') and " ~ not_superseded
) }}
union all
{{ scalars_differ(
  'device_unknown',
  "select count(*) from " ~ ref('fct_bioguardia_biodiversity_quality_findings') ~ " where reason = 'device_unknown'",
  "select count(*) from " ~ ref('mart_bioguardia_species_activity') ~ " where zone_id = 'unknown'"
) }}
union all
{{ scalars_differ(
  'biodiversity_event_time_unparsed',
  "select count(*) from " ~ ref('fct_bioguardia_biodiversity_quality_findings') ~ " where reason = 'event_time_unparsed'",
  "select (select count(*) from " ~ source('silver', 'bioguardia_ops__acoustic_detections') ~ " where _event_day is null) + (select count(*) from " ~ source('silver', 'bioguardia_ops__camera_trap_images') ~ " where _event_day is null)"
) }}
