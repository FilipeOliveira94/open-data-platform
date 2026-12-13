{# Staged findings of the export version in force, read from the export-days
   mart (the landed version of each date), not from the findings macro. #}
{%- set findings = ref('fct_bioguardia_restoration_quality_findings') -%}
{%- set staged = source('gold_staging', 'quarantine_findings') -%}
{%- set in_force = "exists (select 1 from " ~ ref('mart_bioguardia_export_days') ~ " e where e.drop_landed and e.source_id = q.source_id and cast(e.export_date as varchar) = regexp_extract(q.quarantine_object_key, '/dt=([^/]+)/', 1) and cast(e.export_version as bigint) = cast(regexp_extract(q.quarantine_object_key, '-v([0-9]+)/', 1) as bigint))" -%}
{%- set lots = source('silver', 'bioguardia_ops__planting_lots') -%}
{{ scalars_differ(
  'restoration_contract_violation',
  "select count(*) from " ~ findings ~ " where issue_class = 'contract_violation'",
  "select count(*) from " ~ staged ~ " q where q.source_id = 'bioguardia_ops' and q.dataset in ('planting_lots', 'canopy_surveys', 'soil_lab_results') and " ~ in_force
) }}
union all
{{ scalars_differ(
  'restoration_zone_unknown',
  "select count(*) from " ~ findings ~ " where reason = 'zone_unknown'",
  "select count(*) from " ~ ref('mart_bioguardia_carbon_stock') ~ " where zone_area_ha is null"
) }}
union all
{{ scalars_differ(
  'restoration_soil_analyte_missing',
  "select count(*) from " ~ findings ~ " where reason = 'soil_analyte_missing'",
  "select count(*) from " ~ bioguardia_soil_samples(source('silver', 'bioguardia_ops__soil_lab_results')) ~ " s where s.soil_carbon_mg_ha is null"
) }}
union all
{{ scalars_differ(
  'restoration_survival_out_of_range',
  "select count(*) from " ~ findings ~ " where reason = 'survival_pct_out_of_range'",
  "select sum(case when survival_pct_30d not between 0 and 100 then 1 else 0 end + case when survival_pct_90d not between 0 and 100 then 1 else 0 end + case when survival_pct_365d not between 0 and 100 then 1 else 0 end) from " ~ lots
) }}
union all
{{ scalars_differ(
  'restoration_event_time_unparsed',
  "select count(*) from " ~ findings ~ " where reason = 'event_time_unparsed'",
  "select (select count(*) from " ~ lots ~ " where _event_day is null) + (select count(*) from " ~ source('silver', 'bioguardia_ops__canopy_surveys') ~ " where _event_day is null) + (select count(*) from " ~ source('silver', 'bioguardia_ops__soil_lab_results') ~ " where _event_day is null)"
) }}
