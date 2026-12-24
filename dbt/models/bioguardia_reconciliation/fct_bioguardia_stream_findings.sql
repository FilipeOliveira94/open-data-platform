{{ bioguardia_stream_config('fct_bioguardia_stream_findings', ['utc_date', 'finding_id'], 'utc_date') }}

-- R2 step 3 (ODP-142): findings of stream completeness. Keys and counts only.
-- A day that is not compared has one finding, its day_status, with the number
-- of devices (records): nothing on that day is called lost. A compared day has
-- one finding per device and reason (business_key = device/date; records =
-- the events the reason counts, or 1 for device_outage and counters_missing):
--   unexplained_loss         missing, and no cause on record
--   device_dropped           missing, and the device says it dropped them
--   gateway_skipped          missing, and the gateway says it skipped them
--   explained_above_missing  causes on record above the loss: a count is wrong
--   unexpected_event         a landed position the device never generated
--   counters_missing         events landed, but the device has no counters row
--   device_outage            offline during the day, and nothing dropped
--   clock_skew               events Silver quarantined for a wrong clock
--   reading_burst            readings above twice the median of the device type
--                            (a chattering sensor, or one in a burning zone)
-- and one per stream (business_key = date/stream):
--   duplicate_events         extra copies; Silver keeps one
--   event_unidentified       events whose id does not name a device and day
-- The device type is the one of the Type 2 version at the end of that date
-- (ODP-175), so a later change of the devices table never changes a past day.
-- A device with no version that day has no type to compare with: no burst.
-- A day is rebuilt when its day_build_id in the completeness mart changes.
-- For bioguardia_stream_checked, which asks whether that table holds events:
-- depends_on: {{ ref('mart_bioguardia_stream_landed') }}
{%- set incremental = is_incremental() %}
with completeness as (
  select c.*
  from {{ ref('mart_bioguardia_stream_completeness') }} as c
  where true
  {%- if incremental and not bioguardia_stream_checked() %}
    and false
  {%- elif incremental %}
    and c.day_build_id not in (select day_build_id from {{ this }})
  {%- endif %}
),

device_days as (
  select c.*, coalesce(d.device_type, 'unknown') as device_type
  from completeness as c
  cross join {{ bioguardia_devices_scd2_ready() }} as ready
  left join {{ source('silver_scd2', 'bioguardia_ops__devices_scd2') }} as d
    on {{ bioguardia_device_as_of('d', 'c', 'utc_date') }}
  where ready.ok and c.day_status = 'compared' and c.device_id <> 'unidentified'
),

-- The exact median (lower of the two for an even count).
type_medians as (
  select
    utc_date,
    device_type,
    element_at(array_sort(array_agg(readings_generated)), (count(*) + 1) / 2) as median_readings
  from device_days
  where readings_generated is not null
  group by utc_date, device_type
),

device_reasons as (
  select
    c.utc_date,
    c.day_build_id,
    c.device_id,
    r.reason,
    r.records
  from device_days as c
  left join type_medians as m on m.utc_date = c.utc_date and m.device_type = c.device_type
  cross join unnest(
    array[
      row('unexplained_loss', case when c.gateway_gap is null then c.unexplained end),
      row('unexplained_loss:gap', case when c.gateway_gap is not null then c.unexplained end),
      row('device_dropped', c.device_dropped),
      row('gateway_skipped', c.gateway_skipped),
      row('explained_above_missing', c.explained_above_missing),
      row('unexpected_event', case when c.above_generated then cast(1 as bigint) end),
      row('counters_missing', case when c.counters_execution_id is null then cast(1 as bigint) end),
      row('device_outage', case when c.outage_seconds > 0 and c.device_dropped = 0 then cast(1 as bigint) end),
      row('clock_skew', c.clock_skew_events),
      row('reading_burst', case when c.device_type <> 'unknown' and c.readings_generated > 2 * m.median_readings then c.readings_generated end)
    ]
  ) as r (reason, records)
  where r.records > 0
),

stream_reasons as (
  select
    c.utc_date,
    c.day_build_id,
    s.stream,
    s.reason,
    sum(s.records) as records
  from completeness as c
  cross join unnest(
    array[
      row('readings', 'duplicate_events', c.readings_copies),
      row('health', 'duplicate_events', c.health_copies),
      row('alerts', 'duplicate_events', c.alerts_copies),
      row('readings', 'event_unidentified', if(c.device_id = 'unidentified', c.readings_landed, 0)),
      row('health', 'event_unidentified', if(c.device_id = 'unidentified', c.health_landed, 0)),
      row('alerts', 'event_unidentified', if(c.device_id = 'unidentified', c.alerts_landed, 0))
    ]
  ) as s (stream, reason, records)
  -- An id without a day is dated by its clock, on whatever day that is.
  where c.day_status = 'compared' or s.reason = 'event_unidentified'
  group by c.utc_date, c.day_build_id, s.stream, s.reason
  having sum(s.records) > 0
),

day_reasons as (
  select utc_date, day_build_id, day_status as reason, count(*) as records
  from completeness
  where day_status <> 'compared'
  group by utc_date, day_build_id, day_status
),

findings as (
  select
    split_part(reason, ':', 1) as reason,
    case split_part(reason, ':', 1)
      when 'device_dropped' then 'bioguardia_ops.device_daily_counters'
      when 'device_outage' then 'bioguardia_ops.device_daily_counters'
      when 'counters_missing' then 'bioguardia_ops.device_daily_counters'
      when 'reading_burst' then 'bioguardia_ops.device_daily_counters'
      when 'gateway_skipped' then 'bioguardia_telemetry.gateway'
      else 'bioguardia_telemetry'
    end as source_dataset,
    utc_date,
    device_id || '/' || cast(utc_date as varchar) as business_key,
    records,
    case reason
      when 'unexplained_loss' then 'Generated events that never landed, with no cause on record'
      when 'unexplained_loss:gap' then 'Generated events that never landed; the gateway recorded a stop that touches this day without counting events per device'
      when 'device_dropped' then 'Events the device dropped when its buffer filled during an outage'
      when 'gateway_skipped' then 'Events older than the device buffer that the gateway skipped after a stop'
      when 'explained_above_missing' then 'Dropped and skipped counts add up to more than the events missing'
      when 'unexpected_event' then 'An event position at or above the count the device generated'
      when 'counters_missing' then 'Events landed from a device with no counters row that day'
      when 'device_outage' then 'The device was offline during the day and dropped nothing'
      when 'clock_skew' then 'Events quarantined because the device clock was wrong; they count as landed'
      when 'reading_burst' then 'Readings generated above twice the median of the device type that day'
    end as detail,
    day_build_id
  from device_reasons
  union all
  select
    reason,
    'bioguardia_telemetry.' || stream,
    utc_date,
    cast(utc_date as varchar) || '/' || stream,
    records,
    case reason
      when 'duplicate_events' then 'Extra copies of landed events; Silver keeps one of each'
      else 'Events whose event_id does not name a device, a day and a position'
    end,
    day_build_id
  from stream_reasons
  union all
  select
    reason,
    case reason when 'no_counters' then 'bioguardia_ops.device_daily_counters' else 'bioguardia_telemetry' end,
    utc_date,
    cast(utc_date as varchar),
    records,
    case reason
      when 'not_streamed' then 'The whole day is before the telemetry stream; loss is not measured'
      when 'stream_partial' then 'The telemetry stream starts inside the day; loss is not measured'
      when 'no_counters' then 'The device counters of the day have not landed; loss is not measured'
      when 'open' then 'Events of the day can still arrive; loss is not measured yet'
    end,
    day_build_id
  from day_reasons
)

select
  cast('r2_stream' as varchar) as check_name,
  {{ finding_id("array['r2_stream', reason, business_key]") }} as finding_id,
  cast(reason as varchar) as reason,
  cast(source_dataset as varchar) as source_dataset,
  utc_date,
  cast(business_key as varchar) as business_key,
  records,
  cast(detail as varchar) as detail,
  day_build_id
from findings
