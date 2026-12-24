{# After a good build the record of loaded days (ODP-201) names every landed
   (source, export date), read from the Silver manifests, and shows every gap
   of the calendar it copies.

   Only a build that held a telemetry mart back (calendar.telemetry_held,
   ODP-204) may leave a landed day out. Even then every day the record names
   has landed, which the last check asks in every state. #}
{%- set kept = " and not exists (select 1 from " ~ ref('gold_bioguardia_export_days') ~ " where telemetry_held)" %}
{%- set manifests = "(select 'bioguardia_ops' as s, export_date as d, \"rows\" as n from " ~ source('silver', 'bioguardia_ops__export_manifest') ~ " union all select 'bioguardia_finance', export_date, \"rows\" from " ~ source('silver', 'bioguardia_finance__export_manifest') ~ ") m" %}
{{ keys_differ(
  'mart_bioguardia_export_days_landed',
  "select source_id || '|' || cast(export_date as varchar) || '|' || cast(rows_landed as varchar) as key_value from " ~ ref('mart_bioguardia_export_days') ~ " where drop_landed" ~ kept,
  "select s || '|' || cast(d as varchar) || '|' || cast(sum(n) as varchar) as key_value from " ~ manifests ~ " where true" ~ kept ~ " group by s, d"
) }}
union all
{{ keys_differ(
  'mart_bioguardia_export_days_gaps',
  "select source_id || '|' || cast(export_date as varchar) as key_value from " ~ ref('mart_bioguardia_export_days') ~ " where not drop_landed" ~ kept,
  "select source_id || '|' || cast(export_date as varchar) as key_value from " ~ ref('gold_bioguardia_export_days') ~ " where not drop_landed" ~ kept
) }}
union all
select
  'mart_bioguardia_export_days_not_landed' as check_name,
  r.source_id || '|' || cast(r.export_date as varchar) as key_value,
  'left_only' as side
from {{ ref('mart_bioguardia_export_days') }} as r
where r.drop_landed
  and not exists (select 1 from {{ manifests }} where m.s = r.source_id and m.d = r.export_date)
