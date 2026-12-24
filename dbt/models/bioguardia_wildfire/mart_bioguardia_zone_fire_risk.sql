{{ gold_local_days_config('bioguardia_wildfire', 'mart_bioguardia_zone_fire_risk', ['zone_id', 'event_day']) }}

-- Fire signals per zone and local (-03:00) day (ODP-102): smoke, heat, a
-- satellite hotspot and strong wind, and the risk level their number gives. A
-- zone-day has a row when a smoke or weather sensor reported or a hotspot fell
-- in the zone, for the days between the first and the last landed ops drop.
--
-- The level is an observation of the day, not the zone's monthly
-- fire_risk_class, which is an assessment. Wind alone is no sign of fire, so it
-- counts only next to another signal. Smoke is calibrated in Silver as of the
-- event time; heat and wind sensors arrive calibrated from the factory. A daily
-- mean of smoke is left out: a burning zone's sensors send a reading a second,
-- so a mean over readings leans to the fire.
--
-- A missing sensor is NULL with 0 observed hours, never "no smoke". Hotspots
-- are NULL on a day whose drop did not land and that has none. The level is
-- NULL when neither smoke nor the satellite was observed, and for zone unknown,
-- which gathers the sensors without a zone.
--
-- Incremental by local day (macros/gold_local_days.sql): only the days whose
-- zone-hours, hotspots or landed drop changed are read. A changed limit
-- (dbt_project.yml) changes no input, so it needs --full-refresh.
{%- set changes = gold_local_day_changes(telemetry=['readings_zone_hour'], daily=['fire_hotspots']) %}
{{ gold_local_days_marker(changes) }}
with days as (
  select local_days.event_day, local_days.day_build_id, c.drop_landed
  from {{ gold_local_day_rows(changes) }}
  inner join {{ ref('gold_bioguardia_export_days') }} as c
    on c.source_id = 'bioguardia_ops'
    and c.export_date = local_days.event_day
),

sensors as (
  select
    zone_id,
    {{ bioguardia_local_day('event_hour') }} as event_day,
    max(case when metric = 'smoke_ppm' then value_max end) as smoke_ppm_max,
    max(case when metric = 'temp_c' then value_max end) as heat_c_max,
    count_if(metric = 'smoke_ppm' and value_max >= {{ var('bioguardia_fire_smoke_ppm') }}) as smoke_alert_hours,
    max(case when metric = 'wind_speed_ms' then value_mean end) as wind_speed_ms_peak_hour,
    count_if(metric = 'smoke_ppm') as smoke_hours_observed,
    count_if(metric = 'wind_speed_ms') as wind_hours_observed
  from {{ bioguardia_fire_weather_hours(source('silver_telemetry_marts', 'bioguardia_telemetry__readings_zone_hour')) }} as h
  where {{ gold_local_hours('event_hour', changes['days']) }}
  group by zone_id, {{ bioguardia_local_day('event_hour') }}
),

hotspots as (
  select
    zone_id,
    _event_day as event_day,
    count(*) as hotspot_count,
    sum(frp_mw) as hotspot_frp_mw
  from {{ source('silver', 'bioguardia_ops__fire_hotspots') }}
  where zone_id is not null
    and {{ _gold_in_dates('_event_day', changes['days']) }}
  group by zone_id, _event_day
),

zone_days as (
  select zone_id, event_day from sensors
  union
  select zone_id, event_day from hotspots
),

measured as (
  select
    z.zone_id,
    z.event_day,
    s.smoke_ppm_max,
    s.heat_c_max,
    case when s.smoke_hours_observed > 0 then s.smoke_alert_hours end as smoke_alert_hours,
    s.wind_speed_ms_peak_hour,
    case when h.hotspot_count is not null then h.hotspot_count when d.drop_landed then 0 end as hotspot_count,
    case when h.hotspot_count is not null then h.hotspot_frp_mw when d.drop_landed then 0 end as hotspot_frp_mw,
    s.smoke_ppm_max >= {{ var('bioguardia_fire_smoke_ppm') }} as smoke_signal,
    s.heat_c_max >= {{ var('bioguardia_fire_heat_c') }} as heat_signal,
    case when h.hotspot_count is not null then true when d.drop_landed then false end as hotspot_signal,
    s.wind_speed_ms_peak_hour >= {{ var('bioguardia_fire_wind_ms') }} as windy,
    coalesce(s.smoke_hours_observed, 0) as smoke_hours_observed,
    coalesce(s.wind_hours_observed, 0) as wind_hours_observed,
    d.drop_landed as ops_drop_landed,
    d.day_build_id
  from zone_days as z
  inner join days as d
    on d.event_day = z.event_day
  left join sensors as s
    on s.zone_id = z.zone_id
    and s.event_day = z.event_day
  left join hotspots as h
    on h.zone_id = z.zone_id
    and h.event_day = z.event_day
),

signaled as (
  select
    m.*,
    case
      when windy is not null
        then windy and (coalesce(smoke_signal, false) or coalesce(heat_signal, false) or coalesce(hotspot_signal, false))
    end as wind_signal
  from measured as m
),

counted as (
  select
    s.*,
    cast(coalesce(smoke_signal, false) as bigint)
      + cast(coalesce(heat_signal, false) as bigint)
      + cast(coalesce(hotspot_signal, false) as bigint)
      + cast(coalesce(wind_signal, false) as bigint) as fire_signals
  from signaled as s
)

select
  zone_id,
  event_day,
  smoke_ppm_max,
  heat_c_max,
  smoke_alert_hours,
  wind_speed_ms_peak_hour,
  hotspot_count,
  hotspot_frp_mw,
  smoke_signal,
  heat_signal,
  hotspot_signal,
  wind_signal,
  fire_signals,
  case
    when zone_id = 'unknown' or (smoke_hours_observed = 0 and hotspot_signal is null) then null
    when fire_signals = 0 then 'low'
    when fire_signals = 1 then 'moderate'
    when fire_signals = 2 then 'high'
    when fire_signals = 3 then 'very_high'
    else 'extreme'
  end as fire_risk_level,
  smoke_hours_observed,
  wind_hours_observed,
  ops_drop_landed,
  day_build_id
from counted
