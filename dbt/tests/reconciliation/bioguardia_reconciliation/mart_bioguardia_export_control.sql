{# Every table entry of every Bronze manifest has its 'rows' measure, with the
   manifest's row count; and each table's Bronze rows add up to the Bronze
   table (an independent count, outside the model's parsing). #}
{{ keys_differ(
  'mart_bioguardia_export_control_entries',
  "select source_id || '|' || execution_id || '|' || table_name || '|' || cast(cast(manifest_value as bigint) as varchar) as key_value from " ~ ref('mart_bioguardia_export_control') ~ " where measure = 'rows' and manifest_value is not null",
  "select source_id || '|' || execution_id || '|' || table_name || '|' || cast(manifest_rows as varchar) as key_value from " ~ bioguardia_bronze_manifest()
) }}
{% for t in bioguardia_export_tables() %}
union all
{{ scalars_differ(
  'mart_bioguardia_export_control_rows_' ~ t['table'],
  "select coalesce(cast(sum(bronze_value) as bigint), 0) from " ~ ref('mart_bioguardia_export_control') ~ " where measure = 'rows' and source_id = '" ~ t['source'] ~ "' and table_name = '" ~ t['table'] ~ "'",
  "select count(*) from " ~ source('bronze', t['source'] ~ '__' ~ t['table']) ~ " where execution_id in (select execution_id from " ~ source('bronze', t['source'] ~ '__export_manifest') ~ ")"
) }}
{% endfor %}
