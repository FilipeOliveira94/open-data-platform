{{ bioguardia_stream_config('mart_bioguardia_stream_completeness', ['utc_date', 'device_id'], 'utc_date') }}

-- R2 step 2 (ODP-142): generated against landed events, per device and UTC
-- day. Generated counts are the device's own (Silver device_daily_counters);
-- landed counts come from mart_bioguardia_stream_landed.
--   missing_events   generated - landed, summed over the streams that miss
--                    any, split by the causes on record, in this order:
--   device_dropped   the device's own count of messages it dropped;
--   gateway_skipped  events the gateway says it skipped after a stop;
--   unexplained      the rest: no cause on record.
-- The sources count causes per device and day, not per stream (Filipe,
-- 2026-12-22), so the classes are too. Causes above the loss are not hidden:
-- explained_above_missing keeps the excess.
-- day_status, one per day; the loss columns are NULL unless it is compared:
--   not_streamed     the whole day is before the first landed event, or there
--                    is no telemetry
--   stream_partial   the stream starts (or Kafka had expired) inside the day
--   no_counters      the counters' drop has not landed, or was rejected
--   compared         counters in, and every partition of readings and health
--                    is past the device buffer of the day; kept from then on
--   open             events of the day can still arrive
-- A day is rebuilt when day_build_id, the fingerprint of its inputs, changes.
{%- set incremental = is_incremental() %}
{%- set checked = bioguardia_stream_checked() %}
{%- set ready = bioguardia_stream_ready() %}
with landed as (
  select * from {{ ref('mart_bioguardia_stream_landed') }}
),

counters as (
  select
    device_id,
    utc_date,
    cast(readings_generated as bigint) as readings_generated,
    cast(health_generated as bigint) as health_generated,
    cast(alerts_generated as bigint) as alerts_generated,
    cast(messages_dropped as bigint) as messages_dropped,
    cast(outage_seconds as bigint) as outage_seconds,
    execution_id
  from {{ source('silver', 'bioguardia_ops__device_daily_counters') }}
  where utc_date is not null
),

-- The gateway's records, once each (Bronze is at-least-once). A record that
-- does not parse explains nothing, so its events stay unexplained.
gateway as (
  {%- if ready %}
  select
    json_extract_scalar(record, '$.record_type') as record_type,
    try(from_iso8601_timestamp(json_extract_scalar(record, '$.restart_at'))) as restart_at,
    try(from_iso8601_timestamp(json_extract_scalar(record, '$.last_checkpoint'))) as last_checkpoint,
    try(cast(json_extract_scalar(record, '$.utc_date') as date)) as utc_date,
    try(cast(json_extract(record, '$.devices') as map(varchar, bigint))) as devices
  from (
    select try(json_parse(from_utf8(min_by(payload, kafka_offset)))) as record
    from {{ source('bronze_telemetry', 'bioguardia_telemetry__gateway') }}
    where record_id is not null
    group by record_id
  )
  {%- else %}
  select
    cast(null as varchar) as record_type,
    cast(null as timestamp(3) with time zone) as restart_at,
    cast(null as timestamp(3) with time zone) as last_checkpoint,
    cast(null as date) as utc_date,
    cast(null as map(varchar, bigint)) as devices
  where false
  {%- endif %}
),

restarts as (
  select restart_at, min(last_checkpoint) as last_checkpoint
  from gateway
  where record_type = 'restart'
  group by restart_at
),

-- A producer that stops again before it saves a checkpoint reports the same
-- stop twice, the second time with every skip of the first: the largest count
-- per checkpoint is the stop's. Different checkpoints add up; a stop during
-- the catch-up of another can still repeat late uploads (epic doc, limits).
skips as (
  select utc_date, device_id, sum(skipped) as skipped
  from (
    select g.utc_date, d.device_id, max(d.skipped) as skipped
    from gateway as g
    left join restarts as r on r.restart_at = g.restart_at
    cross join unnest(g.devices) as d (device_id, skipped)
    where g.record_type = 'skipped_detail' and g.utc_date is not null
    group by g.utc_date, d.device_id, coalesce(r.last_checkpoint, g.restart_at)
  )
  group by utc_date, device_id
),

-- Stops the gateway could not count per device. An unreadable checkpoint
-- hides when the stop began, so the day before counts as touched too.
gaps as (
  select d.utc_date, min(g.record_type) as gateway_gap
  from gateway as g
  cross join unnest(sequence(
    case g.record_type
      -- At most a year back: sequence() refuses more than 10,000 entries.
      when 'gap_too_long' then greatest(
        cast((g.last_checkpoint - interval '{{ var("bioguardia_stream_buffer_hours") }}' hour) at time zone 'UTC' as date),
        cast(g.restart_at at time zone 'UTC' as date) - interval '366' day
      )
      else cast(g.restart_at at time zone 'UTC' as date) - interval '1' day
    end,
    cast(g.restart_at at time zone 'UTC' as date)
  )) as d (utc_date)
  where g.record_type in ('checkpoint_unreadable', 'gap_too_long')
    and g.restart_at is not null
    and (g.record_type = 'checkpoint_unreadable' or g.last_checkpoint <= g.restart_at)
  group by d.utc_date
),

partitions as (
  select
    stream,
    kafka_partition,
    min(first_offset) as first_offset,
    min(first_kafka_ts) as first_kafka_ts,
    max(last_event_time) as last_event_time
  from landed
  group by stream, kafka_partition
),

-- floor_at: from when every event is expected to have landed. A partition
-- whose first landed offset is above 0 lost its head to Kafka's retention
-- before the stream read it. progress_at: the clock of the slowest partition.
stream_window as (
  select
    greatest(
      min(first_kafka_ts),
      coalesce(max(case when first_offset > 0 then first_kafka_ts end), min(first_kafka_ts))
    ) as floor_at,
    min(case when stream in ('readings', 'health') then coalesce(last_event_time, first_kafka_ts) end) as progress_at
  from partitions
),

landed_days as (
  select
    utc_date,
    checksum(cast(row(clock_date, stream, device_id, events, copies, clock_skew_events, last_position)
      as row(a date, b varchar, c varchar, d bigint, e bigint, f bigint, g bigint))) as inputs
  from landed
  group by utc_date
),

counter_days as (
  select
    utc_date,
    checksum(cast(row(device_id, readings_generated, health_generated, alerts_generated, messages_dropped, outage_seconds, execution_id)
      as row(a varchar, b bigint, c bigint, d bigint, e bigint, f bigint, g varchar))) as inputs
  from counters
  group by utc_date
),

skip_days as (
  select
    utc_date,
    checksum(cast(row(device_id, skipped) as row(a varchar, b bigint))) as inputs
  from skips
  group by utc_date
),

{% if incremental -%}
-- A day compared once stays compared. Otherwise a loss that takes the first or
-- the last events of the stream would move its start or its progress, and turn
-- the days it emptied into days that are not measured.
compared_before as (
  select distinct utc_date from {{ this }} where day_status = 'compared'
),

{% endif -%}
day_inputs as (
  select
    d.utc_date,
    case
      {%- if incremental %}
      when b.utc_date is not null and c.utc_date is not null then 'compared'
      {%- endif %}
      when w.floor_at is null or {{ bioguardia_utc_midnight("d.utc_date + interval '1' day") }} <= w.floor_at then 'not_streamed'
      when {{ bioguardia_utc_midnight('d.utc_date') }} < w.floor_at then 'stream_partial'
      when c.utc_date is null then 'no_counters'
      -- Buffer, plus 2 h because a clock 2 h ahead passes Silver's window in a
      -- replay and moves the progress, plus 1 h for latency.
      when {{ 'true' if checked else 'false' }}
        and w.progress_at >= {{ bioguardia_utc_midnight("d.utc_date + interval '1' day") }} + interval '{{ var("bioguardia_stream_buffer_hours") + 3 }}' hour
        then 'compared'
      else 'open'
    end as day_status,
    g.gateway_gap,
    l.inputs as landed_inputs,
    c.inputs as counter_inputs,
    s.inputs as skip_inputs
  from (
    select utc_date from landed_days
    union
    select utc_date from counter_days
  ) as d
  cross join stream_window as w
  left join landed_days as l on l.utc_date = d.utc_date
  left join counter_days as c on c.utc_date = d.utc_date
  left join skip_days as s on s.utc_date = d.utc_date
  left join gaps as g on g.utc_date = d.utc_date
  {%- if incremental %}
  left join compared_before as b on b.utc_date = d.utc_date
  {%- endif %}
),

days as (
  select
    utc_date,
    day_status,
    gateway_gap,
    to_hex(sha256(to_utf8(concat_ws('|',
      cast(utc_date as varchar),
      day_status,
      coalesce(gateway_gap, '-'),
      coalesce(to_hex(landed_inputs), '-'),
      coalesce(to_hex(counter_inputs), '-'),
      coalesce(to_hex(skip_inputs), '-')
    )))) as day_build_id
  from day_inputs
),

changed_days as (
  select d.*
  from days as d
  where true
  {%- if incremental and not checked %}
    -- A telemetry Silver run has not passed its checks: change nothing.
    and false
  {%- elif incremental %}
    and not exists (
      select 1 from {{ this }} as built
      where built.utc_date = d.utc_date and built.day_build_id = d.day_build_id
    )
  {%- endif %}
),

parts as (
  select
    utc_date, device_id,
    readings_generated, health_generated, alerts_generated, messages_dropped, outage_seconds, execution_id,
    cast(0 as bigint) as readings_landed, cast(0 as bigint) as health_landed, cast(0 as bigint) as alerts_landed,
    cast(0 as bigint) as readings_copies, cast(0 as bigint) as health_copies, cast(0 as bigint) as alerts_copies,
    cast(0 as bigint) as clock_skew_events,
    cast(-1 as bigint) as readings_last, cast(-1 as bigint) as health_last, cast(-1 as bigint) as alerts_last,
    cast(0 as bigint) as skipped
  from counters
  union all
  select
    utc_date, device_id,
    null, null, null, null, null, null,
    if(stream = 'readings', events, 0), if(stream = 'health', events, 0), if(stream = 'alerts', events, 0),
    if(stream = 'readings', copies, 0), if(stream = 'health', copies, 0), if(stream = 'alerts', copies, 0),
    clock_skew_events,
    if(stream = 'readings', coalesce(last_position, -1), -1), if(stream = 'health', coalesce(last_position, -1), -1), if(stream = 'alerts', coalesce(last_position, -1), -1),
    0
  from landed
  union all
  select
    utc_date, device_id,
    null, null, null, null, null, null,
    0, 0, 0, 0, 0, 0, 0, -1, -1, -1,
    skipped
  from skips
),

device_days as (
  select
    p.utc_date,
    p.device_id,
    arbitrary(d.day_status) as day_status,
    arbitrary(d.day_build_id) as day_build_id,
    arbitrary(d.gateway_gap) as gateway_gap,
    -- One counters row per device and day: sum keeps NULL when there is none.
    sum(p.readings_generated) as readings_generated,
    sum(p.health_generated) as health_generated,
    sum(p.alerts_generated) as alerts_generated,
    sum(p.messages_dropped) as messages_dropped,
    sum(p.outage_seconds) as outage_seconds,
    max(p.execution_id) as counters_execution_id,
    sum(p.readings_landed) as readings_landed,
    sum(p.health_landed) as health_landed,
    sum(p.alerts_landed) as alerts_landed,
    sum(p.readings_copies) as readings_copies,
    sum(p.health_copies) as health_copies,
    sum(p.alerts_copies) as alerts_copies,
    sum(p.clock_skew_events) as clock_skew_events,
    max(p.readings_last) as readings_last,
    max(p.health_last) as health_last,
    max(p.alerts_last) as alerts_last,
    sum(p.skipped) as gateway_skipped_reported
  from parts as p
  inner join changed_days as d on d.utc_date = p.utc_date
  group by p.utc_date, p.device_id
),

compared as (
  select
    *,
    case when day_status = 'compared' then greatest(coalesce(readings_generated, 0) - readings_landed, 0) end as readings_missing,
    case when day_status = 'compared' then greatest(coalesce(health_generated, 0) - health_landed, 0) end as health_missing,
    case when day_status = 'compared' then greatest(coalesce(alerts_generated, 0) - alerts_landed, 0) end as alerts_missing,
    -- Positions count from 0, so one at or above the count was never generated.
    counters_execution_id is not null and (
      readings_last >= readings_generated
      or health_last >= health_generated
      or alerts_last >= alerts_generated
    ) as above_generated
  from device_days
),

classed as (
  select
    *,
    readings_missing + health_missing + alerts_missing as missing_events,
    least(readings_missing + health_missing + alerts_missing, coalesce(messages_dropped, 0)) as device_dropped
  from compared
)

select
  utc_date,
  cast(device_id as varchar) as device_id,
  cast(day_status as varchar) as day_status,
  readings_generated,
  readings_landed,
  readings_missing,
  readings_copies,
  health_generated,
  health_landed,
  health_missing,
  health_copies,
  alerts_generated,
  alerts_landed,
  alerts_missing,
  alerts_copies,
  missing_events,
  messages_dropped,
  gateway_skipped_reported,
  device_dropped,
  least(missing_events - device_dropped, gateway_skipped_reported) as gateway_skipped,
  missing_events - device_dropped - least(missing_events - device_dropped, gateway_skipped_reported) as unexplained,
  case
    when day_status = 'compared'
    then greatest(coalesce(messages_dropped, 0) + gateway_skipped_reported - missing_events, 0)
  end as explained_above_missing,
  case when day_status = 'compared' then above_generated end as above_generated,
  clock_skew_events,
  outage_seconds,
  cast(gateway_gap as varchar) as gateway_gap,
  cast(counters_execution_id as varchar) as counters_execution_id,
  cast(day_build_id as varchar) as day_build_id
from classed
