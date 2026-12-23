{# After a good build the record of loaded days (ODP-201) names every landed
   (source, export date), read from the Silver manifests, and shows every gap
   of the calendar it copies. #}
{{ keys_differ(
  'mart_bioguardia_export_days_landed',
  "select source_id || '|' || cast(export_date as varchar) || '|' || cast(rows_landed as varchar) as key_value from " ~ ref('mart_bioguardia_export_days') ~ " where drop_landed",
  "select s || '|' || cast(d as varchar) || '|' || cast(sum(n) as varchar) as key_value from (select 'bioguardia_ops' as s, export_date as d, \"rows\" as n from " ~ source('silver', 'bioguardia_ops__export_manifest') ~ " union all select 'bioguardia_finance', export_date, \"rows\" from " ~ source('silver', 'bioguardia_finance__export_manifest') ~ ") m group by s, d"
) }}
union all
{{ keys_differ(
  'mart_bioguardia_export_days_gaps',
  "select source_id || '|' || cast(export_date as varchar) as key_value from " ~ ref('mart_bioguardia_export_days') ~ " where not drop_landed",
  "select source_id || '|' || cast(export_date as varchar) as key_value from " ~ ref('gold_bioguardia_export_days') ~ " where not drop_landed"
) }}
