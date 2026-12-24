{#
  Shared SQL of the wildfire marts (ODP-102): fire detection, zone fire risk
  and their findings. Thresholds are vars in dbt_project.yml. The statements
  carry names, thresholds and dates only, never a row value (AGENTS.md
  section 8).
#}

{# The config of a wildfire table that every build computes whole and writes
   with one MERGE, so a build that changes nothing commits nothing and one that
   cannot trust its telemetry keeps the last result. #}
{% macro bioguardia_wildfire_table(table_name, unique_key) -%}
{{ config(
    schema='bioguardia_wildfire',
    materialized='incremental',
    incremental_strategy='replace_table',
    unique_key=unique_key,
    on_schema_change='fail',
    properties={
      "format": "'PARQUET'",
      "location": "'" ~ gold_location('bioguardia_wildfire', table_name) ~ "'"
    }
) }}
{%- endmacro %}

{# The incremental strategy of those tables: the model's rows replace the whole
   table. #}
{% macro get_incremental_replace_table_sql(arg_dict) -%}
  {%- if bioguardia_wildfire_held() -%}
    select 0 as telemetry_not_checked
  {%- else -%}
{{ gold_replace_merge_sql(arg_dict, 'true') }}
  {%- endif -%}
{%- endmacro %}

{# Whether this build keeps the wildfire tables as they are. #}
{% macro bioguardia_wildfire_held() -%}
  {{ return(not bioguardia_stream_checked()) }}
{%- endmacro %}

{# Whether the models read telemetry. When its tables are absent, or this build
   is held, they read none: a stack without telemetry still gets its fires from
   the satellite and the reports, and a held build never touches a table that
   may be missing or half written. While dbt parses, the answer is yes, so the
   graph always has the telemetry sources. #}
{% macro bioguardia_wildfire_reads_telemetry() -%}
  {%- if not execute -%}{{ return(true) }}{%- endif -%}
  {{ return(bioguardia_stream_ready() and not bioguardia_wildfire_held()) }}
{%- endmacro %}

{# The ground alerts a fire raises, in the zone each device had at the end of
   the local (-03:00) day. zone_id is NULL when the devices Type 2 table has no
   version of the device. A relation for FROM: event_id, signal_at, event_day,
   zone_id, device_known. #}
{% macro bioguardia_fire_alerts() -%}
(
  {%- if bioguardia_wildfire_reads_telemetry() %}
    select
      x.event_id,
      x.event_time as signal_at,
      x.event_day,
      d.zone_id,
      d.device_id is not null as device_known
    from (
      select event_id, device_id, event_time, {{ bioguardia_local_day('event_time') }} as event_day
      from {{ source('silver_telemetry', 'bioguardia_telemetry__alerts') }}
      where alert_type in ('smoke_alarm', 'heat_spike')
    ) as x
    cross join {{ bioguardia_devices_scd2_ready() }} as ready
    left join {{ source('silver_scd2', 'bioguardia_ops__devices_scd2') }} as d
      on {{ bioguardia_device_as_of('d', 'x', 'event_day') }}
    where ready.ok
  {%- else %}
    select
      cast(null as varchar) as event_id,
      cast(null as timestamp(6) with time zone) as signal_at,
      cast(null as date) as event_day,
      cast(null as varchar) as zone_id,
      cast(null as boolean) as device_known
    where false
  {%- endif %}
  )
{%- endmacro %}

{# Hourly telemetry per zone, only the hours with a value. A relation for FROM:
   event_hour, zone_id, metric, value_max, value_mean. #}
{% macro bioguardia_fire_weather_hours() -%}
(
  {%- if bioguardia_wildfire_reads_telemetry() %}
    select event_hour, zone_id, metric, value_max, value_mean
    from {{ source('silver_telemetry', 'bioguardia_telemetry__readings_zone_hour') }}
    where value_count > 0
      and (
        (device_type = 'smoke_heat' and metric in ('smoke_ppm', 'temp_c'))
        or (device_type = 'weather' and metric = 'wind_speed_ms')
      )
  {%- else %}
    select
      cast(null as timestamp(6) with time zone) as event_hour,
      cast(null as varchar) as zone_id,
      cast(null as varchar) as metric,
      cast(null as double) as value_max,
      cast(null as double) as value_mean
    where false
  {%- endif %}
  )
{%- endmacro %}

{# The local (-03:00) day of an instant, the offset of _event_day. #}
{% macro bioguardia_local_day(instant) -%}
cast(({{ instant }}) at time zone '-03:00' as date)
{%- endmacro %}

{# Minutes from one instant to a later one; NULL when either is missing. #}
{% macro bioguardia_minutes_between(earlier, later) -%}
cast(date_diff('millisecond', {{ earlier }}, {{ later }}) as double) / 60000.0
{%- endmacro %}
