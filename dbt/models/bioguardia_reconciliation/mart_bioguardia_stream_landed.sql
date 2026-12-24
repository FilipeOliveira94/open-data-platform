{{ bioguardia_stream_config('mart_bioguardia_stream_landed', ['clock_date', 'utc_date', 'stream', 'device_id'], 'clock_date') }}

-- R2 step 1 (ODP-142): the telemetry events that landed, per device, UTC day
-- and stream. Readings and health are the Silver rows plus the quarantine (a
-- quarantined event landed); alerts are the distinct Bronze ids, the same
-- events as Silver plus its quarantine (ODP-203).
--   clock_date   UTC date of the event_time the device wrote, the partition
--                read; 1970-01-01 when it did not parse. Only for incremental
--                builds: a wrong clock moves it.
--   utc_date     the day the device generated the event, from event_id
--                (<device>-<yyyymmdd>-<R|H|A><position>). Counts compare on it.
--   device_id    from event_id too; 'unidentified' when the id has another
--                shape, with utc_date = clock_date.
-- Macros, and which dates a build reads: macros/bioguardia_stream.sql.
-- The counters' Silver mark selects this model, so the three R2 tables build
-- with every ops drop (ODP-147 selection):
-- depends_on: {{ source('silver', 'bioguardia_ops__device_daily_counters') }}
{%- set changes = bioguardia_stream_changes() %}
{%- set dates = changes['dates'] %}
with source_state as (
  select * from {{ bioguardia_stream_state_rows(changes['states']) }}
),

{%- if bioguardia_stream_ready() %}

timed as (
  {%- for stream in ['readings', 'health'] %}
  select
    cast(event_hour at time zone 'UTC' as date) as clock_date,
    '{{ stream }}' as stream,
    event_id,
    cast(_copies as bigint) as copies,
    false as clock_skewed,
    kafka_partition,
    kafka_offset,
    kafka_ts,
    event_time as accepted_time
  from {{ source('silver_telemetry', 'bioguardia_telemetry__' ~ stream) }}
  where {{ bioguardia_stream_hours('event_hour', dates) }}
  union all
  select
    cast(event_hour at time zone 'UTC' as date),
    '{{ stream }}',
    event_id,
    cast(_copies as bigint),
    reason in ('clock_ahead', 'clock_behind'),
    kafka_partition,
    kafka_offset,
    kafka_ts,
    cast(null as timestamp(6) with time zone)
  from {{ source('silver_telemetry', 'bioguardia_telemetry__' ~ stream ~ '_quarantine') }}
  where event_hour is not null
    and {{ bioguardia_stream_hours('event_hour', dates) }}
  {%- if not loop.last %}
  union all
  {%- endif %}
  {%- endfor %}
),

-- Rows Silver did not deduplicate: quarantine rows without a time (one row
-- per Bronze record) and Bronze alerts.
raw_records as (
  {%- for stream in ['readings', 'health'] %}
  select
    date '1970-01-01' as clock_date,
    '{{ stream }}' as stream,
    event_id,
    kafka_partition,
    kafka_offset,
    kafka_ts
  from {{ source('silver_telemetry', 'bioguardia_telemetry__' ~ stream ~ '_quarantine') }}
  where event_hour is null
    and {{ 'true' if '1970-01-01' in dates else 'false' }}
  union all
  {%- endfor %}
  select
    event_day,
    'alerts',
    event_id,
    kafka_partition,
    kafka_offset,
    kafka_ts
  from {{ source('bronze_telemetry', 'bioguardia_telemetry__alerts') }}
  where {{ _gold_in_dates('event_day', dates) }}
),

raw_events as (
  select
    clock_date,
    stream,
    event_id,
    count(*) as copies,
    false as clock_skewed,
    min_by(kafka_partition, kafka_ts) as kafka_partition,
    min_by(kafka_offset, kafka_ts) as kafka_offset,
    min(kafka_ts) as kafka_ts,
    cast(null as timestamp(6) with time zone) as accepted_time
  from raw_records
  -- A record without an id is its own event.
  group by clock_date, stream, event_id,
    case when event_id is null then cast(kafka_partition as varchar) || ':' || cast(kafka_offset as varchar) end
),

events as (
  select *, coalesce(trim(trailing '0123456789' from event_id), '') as id_prefix from timed
  union all
  select *, coalesce(trim(trailing '0123456789' from event_id), '') from raw_events
),

-- One group per id prefix first: the ids are parsed once per device-day, not
-- once per event.
prefixes as (
  select
    clock_date,
    stream,
    id_prefix,
    count(*) as events,
    sum(copies - 1) as copies,
    count_if(clock_skewed) as clock_skew_events,
    max(try_cast(substr(event_id, length(id_prefix) + 1) as bigint)) as last_position,
    min_by(kafka_partition, kafka_offset) as kafka_partition,
    min(kafka_offset) as first_offset,
    min(kafka_ts) as first_kafka_ts,
    max(accepted_time) as last_event_time
  from events
  group by clock_date, stream, id_prefix
),

parsed as (
  select
    *,
    case
      when last_position is not null
        and regexp_like(id_prefix, '^.+-[0-9]{8}-' || case stream when 'readings' then 'R' when 'health' then 'H' else 'A' end || '$')
      then try(cast(date_parse(substr(id_prefix, length(id_prefix) - 9, 8), '%Y%m%d') as date))
    end as id_date
  from prefixes
),

identified as (
  select
    *,
    coalesce(id_date, clock_date) as utc_date,
    case when id_date is null then 'unidentified' else substr(id_prefix, 1, length(id_prefix) - 11) end as device_id
  from parsed
)

select
  e.clock_date,
  e.utc_date,
  e.stream,
  cast(e.device_id as varchar) as device_id,
  sum(e.events) as events,
  sum(e.copies) as copies,
  sum(e.clock_skew_events) as clock_skew_events,
  max(case when e.id_date is not null then e.last_position end) as last_position,
  cast(min_by(e.kafka_partition, e.first_offset) as bigint) as kafka_partition,
  min(e.first_offset) as first_offset,
  cast(min(e.first_kafka_ts) as timestamp(6) with time zone) as first_kafka_ts,
  cast(max(e.last_event_time) as timestamp(6) with time zone) as last_event_time,
  max(s.source_state) as source_state
from identified as e
left join source_state as s on s.clock_date = e.clock_date and s.stream = e.stream
group by e.clock_date, e.utc_date, e.stream, e.device_id

{%- else %}

-- A batch-only stack: no telemetry table, so nothing landed.
nothing as (select 1 as one where false)

select
  cast(null as date) as clock_date,
  cast(null as date) as utc_date,
  cast(null as varchar) as stream,
  cast(null as varchar) as device_id,
  cast(null as bigint) as events,
  cast(null as bigint) as copies,
  cast(null as bigint) as clock_skew_events,
  cast(null as bigint) as last_position,
  cast(null as bigint) as kafka_partition,
  cast(null as bigint) as first_offset,
  cast(null as timestamp(6) with time zone) as first_kafka_ts,
  cast(null as timestamp(6) with time zone) as last_event_time,
  cast(null as bigint) as source_state
from nothing

{%- endif %}
