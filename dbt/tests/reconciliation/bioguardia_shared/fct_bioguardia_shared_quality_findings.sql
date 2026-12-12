{# Staged findings of the export version in force, read from the export-days
   mart (the landed version of each date), not from the findings macro. #}
{%- set staged = source('gold_staging', 'quarantine_findings') -%}
{%- set in_force = "exists (select 1 from " ~ ref('mart_bioguardia_export_days') ~ " e where e.drop_landed and e.source_id = q.source_id and cast(e.export_date as varchar) = regexp_extract(q.quarantine_object_key, '/dt=([^/]+)/', 1) and cast(e.export_version as bigint) = cast(regexp_extract(q.quarantine_object_key, '-v([0-9]+)/', 1) as bigint))" -%}
{{ scalars_differ(
  'bioguardia_shared_contract_violation',
  "select count(*) from " ~ ref('fct_bioguardia_shared_quality_findings') ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ staged ~ " q where ((q.source_id = 'bioguardia_ops' and q.dataset in ('zones', 'reserves', 'species', 'export_manifest')) or (q.source_id = 'bioguardia_finance' and q.dataset = 'export_manifest')) and " ~ in_force
) }}
union all
{{ scalars_differ(
  'export_date_missing',
  "select count(*) from " ~ ref('fct_bioguardia_shared_quality_findings') ~ " where reason = 'export_date_missing'",
  "select count(*) from " ~ ref('mart_bioguardia_export_days') ~ " where not drop_landed"
) }}
