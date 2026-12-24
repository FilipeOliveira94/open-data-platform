{# R2: every telemetry row Silver holds (and every Bronze alert) is counted
   once: per clock date and stream, events + copies equal the Bronze records
   behind them. An independent count, without ids. Only dates whose files are
   still the ones the model read: a stream keeps writing after the build. On a
   batch-only stack both sides are empty. #}
{%- set ready = bioguardia_stream_ready() %}
{%- set current_dates %}
(
  select distinct l.clock_date, l.stream
  from {{ ref('mart_bioguardia_stream_landed') }} as l
  inner join {{ bioguardia_stream_source_state() }} as s
    on s.clock_date = l.clock_date and s.stream = l.stream and s.source_state = l.source_state
)
{%- endset %}
{%- set held %}
{%- if ready %}
select cast(h.clock_date as varchar) || '|' || h.stream || '|' || cast(sum(h.records) as varchar) as key_value
from (
  {%- for stream in ['readings', 'health'] %}
  {%- for suffix in ['', '_quarantine'] %}
  select coalesce(cast(event_hour at time zone 'UTC' as date), date '1970-01-01') as clock_date, '{{ stream }}' as stream, sum(cast(_copies as bigint)) as records
  from {{ source('silver_telemetry', 'bioguardia_telemetry__' ~ stream ~ suffix) }}
  group by 1
  union all
  {%- endfor %}
  {%- endfor %}
  select event_day, 'alerts', count(*)
  from {{ source('bronze_telemetry', 'bioguardia_telemetry__alerts') }}
  group by 1
) as h
inner join {{ current_dates }} as c on c.clock_date = h.clock_date and c.stream = h.stream
group by h.clock_date, h.stream
{%- else %}
select cast(null as varchar) as key_value where false
{%- endif %}
{%- endset %}
{{ keys_differ(
  'mart_bioguardia_stream_landed_records',
  "select cast(l.clock_date as varchar) || '|' || l.stream || '|' || cast(sum(l.events + l.copies) as varchar) as key_value from " ~ ref('mart_bioguardia_stream_landed') ~ " as l inner join " ~ current_dates ~ " as c on c.clock_date = l.clock_date and c.stream = l.stream group by l.clock_date, l.stream",
  held
) }}
