{# The Bronze records view holds every Bronze row of each export table, and
   a key the R1 models can match (key_json is NULL only with a NULL key). #}
{% for t in bioguardia_export_tables() %}
{{ scalars_differ(
  'int_bioguardia_bronze_records_rows_' ~ t['table'],
  "select count(*) from " ~ ref('int_bioguardia_bronze_records') ~ " where source_id = '" ~ t['source'] ~ "' and table_name = '" ~ t['table'] ~ "'",
  "select count(*) from " ~ source('bronze', t['source'] ~ '__' ~ t['table'])
) }}
union all
{% endfor %}
{{ scalars_differ(
  'int_bioguardia_bronze_records_keys',
  "select count(*) from " ~ ref('int_bioguardia_bronze_records') ~ " where key_json is null or record_index is null or raw_object_key is null",
  "select 0"
) }}
