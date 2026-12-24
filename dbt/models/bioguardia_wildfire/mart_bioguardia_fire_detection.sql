{{ bioguardia_wildfire_table('mart_bioguardia_fire_detection', ['fire_id']) }}

-- One row per fire: when each kind of signal first saw it, and how far apart
-- (ODP-102). No source has a fire id, so a fire is derived: the signals of one
-- zone with no gap above bioguardia_fire_gap_hours (10 h). A generated fire
-- lasts at most 10 h and a satellite passes at most 9 h apart, so gaps inside a
-- fire stay below that; the closest two fires of one zone at scale 1 started
-- 21.5 h apart (July to October 2026, modeled).
--
-- Signals:
--   alert    smoke_alarm and heat_spike of telemetry Silver, in the zone the
--            device had at the end of the local day (ODP-175)
--   hotspot  satellite pixels inside a zone; one outside every zone is left out
--   report   incidents of type wildfire; unauthorized_fire is not a fire here
--            (Filipe, 2026-12-23)
-- Only signals of the reported days count: the local days between the first
-- and the last landed ops drop. A row that landing flagged for another field
-- stays and is counted in flagged_signal_count.
--
-- A lead is NULL when either signal is missing, and negative when the signal
-- named first came later. The mart is computed whole on every build, because a
-- late signal can move a fire's start or join two; an unchanged fire is not
-- rewritten. No reporter, notes or coordinates (Gold boundary).
{%- set gap_seconds = (var('bioguardia_fire_gap_hours') * 3600) | int %}
with days as (
  select export_date, drop_landed
  from {{ ref('gold_bioguardia_export_days') }}
  where source_id = 'bioguardia_ops'
),

reported as (
  select min(export_date) as first_day, max(export_date) as last_day
  from days
),

signals as (
  select zone_id, signal_at, event_day, 'alert' as signal, false as flagged
  from {{ bioguardia_fire_alerts(source('silver_telemetry_marts', 'bioguardia_telemetry__alerts')) }} as a
  union all
  select zone_id, detected_at, _event_day, 'hotspot', coalesce(_quarantined, false)
  from {{ source('silver', 'bioguardia_ops__fire_hotspots') }}
  union all
  select zone_id, reported_at, _event_day, 'report', coalesce(_quarantined, false)
  from {{ source('silver', 'bioguardia_ops__incidents') }}
  where incident_type = 'wildfire'
),

located as (
  select
    s.zone_id,
    s.signal_at,
    s.signal,
    s.flagged,
    lag(s.signal_at) over (partition by s.zone_id order by s.signal_at) as previous_at
  from signals as s
  cross join reported as r
  where s.zone_id is not null
    and s.signal_at is not null
    and s.event_day between r.first_day and r.last_day
),

-- The default frame gives signals of the same instant the same number; a frame
-- by rows would split them by a sort order that nothing fixes.
numbered as (
  select
    zone_id,
    signal_at,
    signal,
    flagged,
    sum(case when date_diff('millisecond', previous_at, signal_at) <= {{ gap_seconds * 1000 }} then 0 else 1 end)
      over (partition by zone_id order by signal_at) as fire_number
  from located
),

fires as (
  select
    zone_id,
    fire_number,
    min(signal_at) as first_signal_at,
    max(signal_at) as last_signal_at,
    min(case when signal = 'alert' then signal_at end) as first_alert_at,
    min(case when signal = 'hotspot' then signal_at end) as first_hotspot_at,
    min(case when signal = 'report' then signal_at end) as first_report_at,
    count_if(signal = 'alert') as alert_count,
    count_if(signal = 'hotspot') as hotspot_count,
    count_if(signal = 'report') as report_count,
    count_if(flagged) as flagged_signal_count
  from numbered
  group by zone_id, fire_number
),

-- Hours in which a smoke sensor of the zone reported while the fire was seen.
observed as (
  select f.zone_id, f.fire_number, count(*) as smoke_hours
  from fires as f
  inner join {{ bioguardia_fire_weather_hours(source('silver_telemetry_marts', 'bioguardia_telemetry__readings_zone_hour')) }} as h
    on h.zone_id = f.zone_id
    and h.event_hour >= date_trunc('hour', f.first_signal_at)
    and h.event_hour <= f.last_signal_at
  where h.metric = 'smoke_ppm'
  group by f.zone_id, f.fire_number
),

-- Days without a landed drop where another signal of the fire could lie.
gaps as (
  select f.zone_id, f.fire_number, count(*) as export_gap_days
  from fires as f
  inner join days as d
    on d.export_date >= {{ bioguardia_local_day("f.first_signal_at - interval '" ~ gap_seconds ~ "' second") }}
    and d.export_date <= {{ bioguardia_local_day("f.last_signal_at + interval '" ~ gap_seconds ~ "' second") }}
  where not d.drop_landed
  group by f.zone_id, f.fire_number
)

select
  f.zone_id || '-' || format_datetime(f.first_signal_at at time zone 'UTC', 'yyyyMMdd''T''HHmm') as fire_id,
  f.zone_id,
  {{ bioguardia_local_day('f.first_signal_at') }} as first_signal_day,
  f.first_signal_at,
  f.last_signal_at,
  f.first_alert_at,
  f.first_hotspot_at,
  f.first_report_at,
  case
    when f.first_alert_at = f.first_signal_at then 'alert'
    when f.first_hotspot_at = f.first_signal_at then 'hotspot'
    else 'report'
  end as first_detected_by,
  {{ bioguardia_minutes_between('f.first_alert_at', 'f.first_report_at') }} as alert_lead_minutes_over_report,
  {{ bioguardia_minutes_between('f.first_alert_at', 'f.first_hotspot_at') }} as alert_lead_minutes_over_hotspot,
  {{ bioguardia_minutes_between('f.first_hotspot_at', 'f.first_report_at') }} as hotspot_lead_minutes_over_report,
  f.alert_count,
  f.hotspot_count,
  f.report_count,
  case
    when f.alert_count > 0 then 'alerted'
    when o.smoke_hours > 0 then 'silent'
    else 'no_sensor_data'
  end as sensor_status,
  -- The reported days end before the fire's 10 h of silence do.
  {{ bioguardia_local_day("f.last_signal_at + interval '" ~ gap_seconds ~ "' second") }} > r.last_day as observation_open,
  coalesce(g.export_gap_days, 0) as export_gap_days,
  f.flagged_signal_count
from fires as f
cross join reported as r
left join observed as o
  on o.zone_id = f.zone_id
  and o.fire_number = f.fire_number
left join gaps as g
  on g.zone_id = f.zone_id
  and g.fire_number = f.fire_number
