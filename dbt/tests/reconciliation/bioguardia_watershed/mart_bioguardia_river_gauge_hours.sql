{# The gauge hours against telemetry Silver, for the days built from the files
   Silver holds now (gold_local_day_state). A day that changed since is built
   by the next Gold build. Without readable telemetry there is nothing to
   compare: the mart is held or empty. -#}
{%- set mart = ref('mart_bioguardia_river_gauge_hours') -%}
{%- set state = gold_local_day_state(['readings_device_hour', 'alerts'], [], true, zones_of='river_gauge') -%}
{%- set readings = source('silver_telemetry_marts', 'bioguardia_telemetry__readings_device_hour') -%}
{%- set alerts = source('silver_telemetry_marts', 'bioguardia_telemetry__alerts') -%}
{%- set local_day = "cast(s.event_hour at time zone '-03:00' as date)" -%}
{%- set current_days = "(select c.event_day from " ~ state ~ " as c inner join " ~ mart ~ " as m on m.event_day = c.event_day and m.day_build_id = c.day_build_id)" -%}
{%- set gauge = "s.device_type = 'river_gauge' and s.metric = 'water_level_cm'" -%}
{% if bioguardia_telemetry_readable() %}
{{ scalars_differ(
  'river_gauge_hours_readings',
  "select coalesce(sum(m.reading_count), 0) from " ~ mart ~ " as m where m.event_day in " ~ current_days,
  "select coalesce(sum(s.reading_count), 0) from " ~ readings ~ " as s where " ~ gauge ~ " and " ~ local_day ~ " in " ~ current_days
) }}
union all
{{ scalars_differ(
  'river_gauge_hours_highest_level',
  "select max(m.level_cm_max) from " ~ mart ~ " as m where m.event_day in " ~ current_days,
  "select max(s.value_max) from " ~ readings ~ " as s where " ~ gauge ~ " and " ~ local_day ~ " in " ~ current_days
) }}
union all
{{ scalars_differ(
  'river_gauge_hours_alerts',
  "select coalesce(sum(m.high_alerts + m.critical_alerts), 0) from " ~ mart ~ " as m where m.event_day in " ~ current_days,
  "select count(distinct s.event_id) from " ~ alerts ~ " as s where s.alert_type like 'water_level_%' and " ~ local_day ~ " in " ~ current_days
) }}
union all
{{ scalars_differ(
  'river_gauge_hours_landed_days_missing',
  "select count(distinct c.event_day) from " ~ state ~ " as c where not c.provisional and c.event_day in (select " ~ local_day ~ " from " ~ readings ~ " as s where " ~ gauge ~ ") and c.event_day not in (select m.event_day from " ~ mart ~ " as m)",
  "0"
) }}
union all
{% endif %}
{{ scalars_differ(
  'river_gauge_hours_final_after_the_last_landed_day',
  "select count(*) from " ~ mart ~ " as m where not m.provisional and m.event_day > (select max(e.export_date) from " ~ ref('gold_bioguardia_export_days') ~ " as e where e.source_id = 'bioguardia_ops' and e.drop_landed)",
  "0"
) }}
