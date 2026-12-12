{# Staged findings in force, read another way than the findings macro: the
   devices snapshot's sidecar counts when Silver holds rows of its execution
   (raw_object_key); an append table's when the export-days mart has its
   date landed at its version. #}
{%- set staged = source('gold_staging', 'quarantine_findings') -%}
{%- set execution = "regexp_extract({}, '/(dt=[^/]+/execution_id=[^/]+)/', 1)" -%}
{%- set in_force = "(case when q.dataset = 'devices' then exists (select 1 from " ~ source('silver', 'bioguardia_ops__devices') ~ " s where " ~ execution.format('s.raw_object_key') ~ " = " ~ execution.format('q.quarantine_object_key') ~ ") else exists (select 1 from " ~ ref('mart_bioguardia_export_days') ~ " e where e.drop_landed and e.source_id = q.source_id and cast(e.export_date as varchar) = regexp_extract(q.quarantine_object_key, '/dt=([^/]+)/', 1) and cast(e.export_version as bigint) = cast(regexp_extract(q.quarantine_object_key, '-v([0-9]+)/', 1) as bigint)) end)" -%}
{{ scalars_differ(
  'bioguardia_biodiversity_contract_violation',
  "select count(*) from " ~ ref('fct_bioguardia_biodiversity_quality_findings') ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ staged ~ " q where q.source_id = 'bioguardia_ops' and q.dataset in ('acoustic_detections', 'camera_trap_images', 'devices') and " ~ in_force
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
