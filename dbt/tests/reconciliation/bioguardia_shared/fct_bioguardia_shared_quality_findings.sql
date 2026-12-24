{# Staged findings in force, read another way than the findings macro: a
   snapshot table's sidecar counts when Silver holds rows of its execution
   (raw_object_key); the export manifest's when the export-days mart has its
   date landed at its version. #}
{%- set staged = source('gold_staging', 'quarantine_findings') -%}
{%- set execution = "regexp_extract({}, '/(dt=[^/]+/execution_id=[^/]+)/', 1)" -%}
{%- set snapshot_executions = "select distinct 'zones' as dataset, " ~ execution.format('raw_object_key') ~ " as execution from " ~ source('silver', 'bioguardia_ops__zones') ~ " union all select distinct 'reserves', " ~ execution.format('raw_object_key') ~ " from " ~ source('silver', 'bioguardia_ops__reserves') ~ " union all select distinct 'species', " ~ execution.format('raw_object_key') ~ " from " ~ source('silver', 'bioguardia_ops__species') -%}
{%- set in_force = "(case when q.dataset = 'export_manifest' then exists (select 1 from " ~ ref('gold_bioguardia_export_days') ~ " e where e.drop_landed and e.source_id = q.source_id and cast(e.export_date as varchar) = regexp_extract(q.quarantine_object_key, '/dt=([^/]+)/', 1) and cast(e.export_version as bigint) = cast(regexp_extract(q.quarantine_object_key, '-v([0-9]+)/', 1) as bigint)) else exists (select 1 from (" ~ snapshot_executions ~ ") s where s.dataset = q.dataset and s.execution = " ~ execution.format('q.quarantine_object_key') ~ ") end)" -%}
{{ scalars_differ(
  'bioguardia_shared_contract_violation',
  "select count(*) from " ~ ref('fct_bioguardia_shared_quality_findings') ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ staged ~ " q where ((q.source_id = 'bioguardia_ops' and q.dataset in ('zones', 'reserves', 'species', 'export_manifest')) or (q.source_id = 'bioguardia_finance' and q.dataset = 'export_manifest')) and " ~ in_force
) }}
union all
{{ scalars_differ(
  'export_date_missing',
  "select count(*) from " ~ ref('fct_bioguardia_shared_quality_findings') ~ " where reason = 'export_date_missing'",
  "select count(*) from " ~ ref('gold_bioguardia_export_days') ~ " where not drop_landed"
) }}
