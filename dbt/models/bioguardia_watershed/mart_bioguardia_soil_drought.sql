{{ gold_local_days_config(
    'bioguardia_watershed', 'mart_bioguardia_soil_drought',
    ['zone_id', 'event_day']
) }}
-- depends_on: {{ ref('gold_bioguardia_export_days') }}
-- Every ops drop selects this model (ODP-147), so the backfill's and the
-- stream's new days are built with it.
-- depends_on: {{ source('silver', 'bioguardia_ops__device_daily_counters') }}

-- Soil-moisture drought index per zone and local (-03:00) day (ODP-204), from
-- the calibrated vwc_pct of telemetry Silver. The day's moisture is the mean
-- of its hourly means, so an hour with an outage weighs like any other.
-- SWDI = 10 x (moisture - field capacity) / (field capacity - wilting point),
-- the Soil Water Deficit Index of Martinez-Fernandez et al. (2015); both
-- limits are dbt vars. Zone 'unknown' mixes devices without a version, so it
-- has a moisture and no index. The mean is taken of decimals: a sum of doubles
-- depends on its order, which moves a mean that is half way between two
-- roundings, and a rebuild has to give the same row.
{%- set field_capacity = var('bioguardia_soil_field_capacity_pct') %}
{%- set wilting_point = var('bioguardia_soil_wilting_point_pct') %}
{%- set changes = gold_local_day_changes(telemetry=['readings_zone_hour'], provisional_days=true) %}
{{ gold_local_days_marker(changes) }}
with days as (
  select * from {{ gold_local_day_rows(changes) }}
),

moisture as (
  {%- if bioguardia_telemetry_readable() %}
  select
    zone_id,
    cast(event_hour at time zone '-03:00' as date) as event_day,
    device_count,
    value_mean
  from {{ source('silver_telemetry_marts', 'bioguardia_telemetry__readings_zone_hour') }}
  where device_type = 'soil_moisture'
    and metric = 'vwc_pct'
    and {{ gold_local_hours('event_hour', changes['days']) }}
  {%- else %}
  select
    cast(null as varchar) as zone_id,
    cast(null as date) as event_day,
    cast(null as bigint) as device_count,
    cast(null as double) as value_mean
  where false
  {%- endif %}
),

zone_days as (
  select
    zone_id,
    event_day,
    max(device_count) as device_count,
    count(value_mean) as observed_hours,
    cast(round(avg(cast(value_mean as decimal(38, 12))), 6) as double) as vwc_pct_mean
  from moisture
  group by zone_id, event_day
),

indexed as (
  select
    *,
    case
      when zone_id <> 'unknown'
        then round(10e0 * (vwc_pct_mean - {{ field_capacity }}) / ({{ field_capacity }} - {{ wilting_point }}), 6)
    end as swdi
  from zone_days
)

select
  i.zone_id,
  i.event_day,
  i.device_count,
  i.observed_hours,
  i.vwc_pct_mean,
  i.swdi,
  case
    when i.swdi >= 0 then 'none'
    when i.swdi >= -2 then 'mild'
    when i.swdi < -2 then 'moderate_or_worse'
  end as drought_level,
  days.provisional,
  days.day_build_id
from indexed as i
inner join days
  on days.event_day = i.event_day
