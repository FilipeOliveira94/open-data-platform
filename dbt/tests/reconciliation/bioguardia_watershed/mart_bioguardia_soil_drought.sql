{# The drought index against telemetry Silver, for the days built from the
   files Silver holds now (gold_local_day_state). The moisture is computed
   another way, from the exact sums. Without readable telemetry there is
   nothing to compare: the mart is held or empty. -#}
{%- set mart = ref('mart_bioguardia_soil_drought') -%}
{%- set state = gold_local_day_state(['readings_zone_hour'], [], true) -%}
{%- set hours = source('silver_telemetry_marts', 'bioguardia_telemetry__readings_zone_hour') -%}
{%- set local_day = "cast(s.event_hour at time zone '-03:00' as date)" -%}
{%- set current_days = "(select c.event_day from " ~ state ~ " as c inner join " ~ mart ~ " as m on m.event_day = c.event_day and m.day_build_id = c.day_build_id)" -%}
{%- set soil = "s.device_type = 'soil_moisture' and s.metric = 'vwc_pct'" -%}
{%- set capacity = var('bioguardia_soil_field_capacity_pct') -%}
{%- set wilting = var('bioguardia_soil_wilting_point_pct') -%}
{% if bioguardia_telemetry_readable() %}
{{ scalars_differ(
  'soil_drought_zone_days',
  "select count(*) from " ~ mart ~ " as m where m.event_day in " ~ current_days,
  "select count(distinct s.zone_id || '|' || cast(" ~ local_day ~ " as varchar)) from " ~ hours ~ " as s where " ~ soil ~ " and " ~ local_day ~ " in " ~ current_days
) }}
union all
{{ scalars_differ(
  'soil_drought_observed_hours',
  "select coalesce(sum(m.observed_hours), 0) from " ~ mart ~ " as m where m.event_day in " ~ current_days,
  "select count_if(s.value_count > 0) from " ~ hours ~ " as s where " ~ soil ~ " and " ~ local_day ~ " in " ~ current_days
) }}
union all
{{ scalars_differ(
  'soil_drought_index_off',
  "select count(*) from " ~ mart ~ " as m left join (select s.zone_id, " ~ local_day ~ " as event_day, sum(cast(s.value_sum as double) / nullif(s.value_count, 0)) / nullif(count_if(s.value_count > 0), 0) as moisture from " ~ hours ~ " as s where " ~ soil ~ " group by 1, 2) as r on r.zone_id = m.zone_id and r.event_day = m.event_day where m.event_day in " ~ current_days ~ " and m.zone_id <> 'unknown' and ((r.moisture is null) <> (m.swdi is null) or abs(m.swdi - 10e0 * (r.moisture - " ~ capacity ~ ") / (" ~ capacity ~ " - " ~ wilting ~ ")) > 1e-4)",
  "0"
) }}
union all
{{ scalars_differ(
  'soil_drought_landed_days_missing',
  "select count(distinct c.event_day) from " ~ state ~ " as c where not c.provisional and c.event_day in (select " ~ local_day ~ " from " ~ hours ~ " as s where " ~ soil ~ ") and c.event_day not in (select m.event_day from " ~ mart ~ " as m)",
  "0"
) }}
union all
{% endif %}
{{ scalars_differ(
  'soil_drought_final_after_the_last_landed_day',
  "select count(*) from " ~ mart ~ " as m where not m.provisional and m.event_day > (select max(e.export_date) from " ~ ref('gold_bioguardia_export_days') ~ " as e where e.source_id = 'bioguardia_ops' and e.drop_landed)",
  "0"
) }}
