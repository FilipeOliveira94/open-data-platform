{# The duplicate keys add up to the Bronze rows Silver dropped as duplicates
   of a key in the same execution: per in-force execution and table of an
   append table, records - 1 summed equals the lineage's duplicate_key_rows
   (change and snapshot tables count theirs row by row, against the Silver
   winner). #}
{%- set append_list = [] %}
{%- for t in bioguardia_export_tables('append') %}{% do append_list.append("'" ~ t['table'] ~ "'") %}{% endfor %}
{{ keys_differ(
  'fct_bioguardia_export_duplicate_keys_append',
  "select d.source_id || '|' || d.execution_id || '|' || d.table_name || '|' || cast(sum(d.records - 1) as varchar) as key_value from " ~ ref('fct_bioguardia_export_duplicate_keys') ~ " as d inner join " ~ ref('mart_bioguardia_export_lineage') ~ " as l on l.source_id = d.source_id and l.execution_id = d.execution_id and l.table_name = d.table_name and l.in_force where d.table_name in (" ~ append_list | join(', ') ~ ") group by d.source_id, d.execution_id, d.table_name",
  "select source_id || '|' || execution_id || '|' || table_name || '|' || cast(duplicate_key_rows as varchar) as key_value from " ~ ref('mart_bioguardia_export_lineage') ~ " where change_type = 'append' and in_force and duplicate_key_rows > 0"
) }}
