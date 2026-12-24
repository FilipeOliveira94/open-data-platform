{{ gold_local_days_config(
    'bioguardia_watershed', 'mart_bioguardia_river_gauge_hours',
    ['device_id', 'hour_start', 'event_day']
) }}
-- depends_on: {{ ref('gold_bioguardia_export_days') }}
-- Every ops drop selects this model (ODP-147), so the backfill's and the
-- stream's new days are built with it.
-- depends_on: {{ source('silver', 'bioguardia_ops__device_daily_counters') }}

-- River level and flood alerts per gauge and local (-03:00) hour (ODP-204).
-- Levels are the calibrated water_level_cm of telemetry Silver. An hour with
-- an alert and no reading keeps a row with a NULL level. The gauge's zone is
-- the one of its Type 2 version at the end of the local day (ODP-175); a gauge
-- without a version counts under 'unknown' and has no calibrated level.
{%- set changes = gold_local_day_changes(
    telemetry=['readings_device_hour', 'alerts'], provisional_days=true, zones_of='river_gauge'
) %}
{{ gold_local_days_marker(changes) }}
with days as (
  select * from {{ gold_local_day_rows(changes) }}
),

levels as (
  {%- if bioguardia_telemetry_readable() %}
  select device_id, event_hour, reading_count, value_count, value_min, value_mean, value_max
  from {{ source('silver_telemetry_marts', 'bioguardia_telemetry__readings_device_hour') }}
  where device_type = 'river_gauge'
    and metric = 'water_level_cm'
    and {{ gold_local_hours('event_hour', changes['days']) }}
  {%- else %}
  select
    cast(null as varchar) as device_id,
    cast(null as timestamp(6) with time zone) as event_hour,
    cast(null as bigint) as reading_count,
    cast(null as bigint) as value_count,
    cast(null as double) as value_min,
    cast(null as double) as value_mean,
    cast(null as double) as value_max
  where false
  {%- endif %}
),

flood as (
  {%- if bioguardia_telemetry_readable() %}
  select
    device_id,
    event_hour,
    count_if(alert_type = 'water_level_high') as high_alerts,
    count_if(alert_type = 'water_level_critical') as critical_alerts
  from {{ source('silver_telemetry_marts', 'bioguardia_telemetry__alerts') }}
  where alert_type in ('water_level_high', 'water_level_critical')
    and {{ gold_local_hours('event_hour', changes['days']) }}
  group by device_id, event_hour
  {%- else %}
  select
    cast(null as varchar) as device_id,
    cast(null as timestamp(6) with time zone) as event_hour,
    cast(null as bigint) as high_alerts,
    cast(null as bigint) as critical_alerts
  where false
  {%- endif %}
),

hours as (
  select
    coalesce(l.device_id, f.device_id) as device_id,
    cast(coalesce(l.event_hour, f.event_hour) at time zone '-03:00' as timestamp(6)) as hour_start,
    cast(coalesce(l.event_hour, f.event_hour) at time zone '-03:00' as date) as event_day,
    coalesce(l.reading_count, 0) as reading_count,
    coalesce(l.value_count, 0) as value_count,
    l.value_min as level_cm_min,
    l.value_mean as level_cm_mean,
    l.value_max as level_cm_max,
    coalesce(f.high_alerts, 0) as high_alerts,
    coalesce(f.critical_alerts, 0) as critical_alerts
  from levels as l
  full outer join flood as f
    on f.device_id = l.device_id
    and f.event_hour = l.event_hour
),

devices as (
  select device_id, zone_id, valid_from, valid_to
  from {{ source('silver_scd2', 'bioguardia_ops__devices_scd2') }}
)

select
  h.device_id,
  coalesce(d.zone_id, 'unknown') as zone_id,
  h.hour_start,
  h.event_day,
  h.reading_count,
  h.value_count,
  h.level_cm_min,
  h.level_cm_mean,
  h.level_cm_max,
  h.high_alerts,
  h.critical_alerts,
  days.provisional,
  days.day_build_id
from hours as h
cross join {{ bioguardia_devices_scd2_ready() }} as ready
inner join days
  on days.event_day = h.event_day
left join devices as d
  on {{ bioguardia_device_as_of('d', 'h', 'event_day') }}
where ready.ok
