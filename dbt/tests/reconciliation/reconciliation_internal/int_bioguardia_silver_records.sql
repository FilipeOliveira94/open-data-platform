{# Every Silver row names the Bronze record it came from, which the lineage
   joins on, and the Silver records view holds every row of each table. #}
{% for t in bioguardia_export_tables() %}
{{ scalars_differ(
  'int_bioguardia_silver_records_rows_' ~ t['table'],
  "select count(*) from " ~ ref('int_bioguardia_silver_records') ~ " where source_id = '" ~ t['source'] ~ "' and table_name = '" ~ t['table'] ~ "'",
  "select count(*) from " ~ source('silver', t['source'] ~ '__' ~ t['table'])
) }}
union all
{% endfor %}
{{ scalars_differ(
  'int_bioguardia_silver_records_lineage',
  "select count(*) from " ~ ref('int_bioguardia_silver_records') ~ " where execution_id is null or raw_object_key is null or record_index is null or key_json is null",
  "select 0"
) }}
