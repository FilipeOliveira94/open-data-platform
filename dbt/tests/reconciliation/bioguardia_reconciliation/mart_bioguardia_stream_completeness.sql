{# R2: per day the mart holds every counters row and every landed event, and
   only a compared day has loss columns, which add up. #}
{%- set mart = ref('mart_bioguardia_stream_completeness') %}
{%- set landed = ref('mart_bioguardia_stream_landed') %}
{%- set counters = source('silver', 'bioguardia_ops__device_daily_counters') %}
{{ keys_differ(
  'mart_bioguardia_stream_completeness_generated',
  "select cast(utc_date as varchar) || '|' || cast(count(*) as varchar) || '|' || cast(sum(readings_generated + health_generated + alerts_generated) as varchar) || '|' || cast(sum(messages_dropped) as varchar) as key_value from " ~ mart ~ " where counters_execution_id is not null group by utc_date",
  "select cast(utc_date as varchar) || '|' || cast(count(*) as varchar) || '|' || cast(sum(cast(readings_generated as bigint) + health_generated + alerts_generated) as varchar) || '|' || cast(sum(messages_dropped) as varchar) as key_value from " ~ counters ~ " where utc_date is not null group by utc_date"
) }}
union all
{{ keys_differ(
  'mart_bioguardia_stream_completeness_landed',
  "select cast(utc_date as varchar) || '|' || cast(sum(readings_landed + health_landed + alerts_landed) as varchar) || '|' || cast(sum(readings_copies + health_copies + alerts_copies) as varchar) as key_value from " ~ mart ~ " group by utc_date having sum(readings_landed + health_landed + alerts_landed) > 0",
  "select cast(utc_date as varchar) || '|' || cast(sum(events) as varchar) || '|' || cast(sum(copies) as varchar) as key_value from " ~ landed ~ " group by utc_date"
) }}
union all
{{ keys_differ(
  'mart_bioguardia_stream_completeness_classes',
  "select day_status || '|' || cast(utc_date as varchar) as key_value from " ~ mart ~ " where (day_status = 'compared') <> (unexplained is not null) or missing_events <> device_dropped + gateway_skipped + unexplained or missing_events <> readings_missing + health_missing + alerts_missing or least(device_dropped, gateway_skipped, unexplained) < 0",
  "select cast(null as varchar) as key_value where false"
) }}
