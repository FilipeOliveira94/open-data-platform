{# Every landed (source, export date) is a landed row, with the manifest's rows;
   every other row is a gap between the first and last landed date. #}
{{ keys_differ(
  'gold_bioguardia_export_days_landed',
  "select source_id || '|' || cast(export_date as varchar) || '|' || cast(rows_landed as varchar) as key_value from " ~ ref('gold_bioguardia_export_days') ~ " where drop_landed",
  "select s || '|' || cast(d as varchar) || '|' || cast(sum(n) as varchar) as key_value from (select 'bioguardia_ops' as s, export_date as d, \"rows\" as n from " ~ source('silver', 'bioguardia_ops__export_manifest') ~ " union all select 'bioguardia_finance', export_date, \"rows\" from " ~ source('silver', 'bioguardia_finance__export_manifest') ~ ") m group by s, d"
) }}
union all
{{ scalars_differ(
  'gold_bioguardia_export_days_span',
  "select count(*) from " ~ ref('gold_bioguardia_export_days'),
  "select coalesce(sum(date_diff('day', lo, hi) + 1), 0) from (select min(export_date) as lo, max(export_date) as hi from " ~ source('silver', 'bioguardia_ops__export_manifest') ~ " union all select min(export_date), max(export_date) from " ~ source('silver', 'bioguardia_finance__export_manifest') ~ ") b where lo is not null"
) }}
