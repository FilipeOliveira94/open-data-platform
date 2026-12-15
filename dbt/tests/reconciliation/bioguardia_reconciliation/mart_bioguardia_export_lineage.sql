{# Every Silver row of each export table comes from an execution the lineage
   counts (silver_rows add up to the Silver table), and each lineage row's
   Bronze count is the control's. #}
{% for t in bioguardia_export_tables() %}
{{ scalars_differ(
  'mart_bioguardia_export_lineage_silver_' ~ t['table'],
  "select coalesce(sum(silver_rows), 0) from " ~ ref('mart_bioguardia_export_lineage') ~ " where source_id = '" ~ t['source'] ~ "' and table_name = '" ~ t['table'] ~ "'",
  "select count(*) from " ~ source('silver', t['source'] ~ '__' ~ t['table'])
) }}
union all
{% endfor %}
{{ keys_differ(
  'mart_bioguardia_export_lineage_bronze_rows',
  "select source_id || '|' || execution_id || '|' || table_name || '|' || cast(bronze_rows as varchar) as key_value from " ~ ref('mart_bioguardia_export_lineage'),
  "select source_id || '|' || execution_id || '|' || table_name || '|' || cast(cast(bronze_value as bigint) as varchar) as key_value from " ~ ref('mart_bioguardia_export_control') ~ " where measure = 'rows'"
) }}
