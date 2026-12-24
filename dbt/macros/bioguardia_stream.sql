{#
  Reconciliation R2, stream completeness (ODP-142): do the telemetry events
  each device generated (Silver device_daily_counters) match the ones that
  landed (telemetry Silver and Bronze)? Three tables, each fed by the one
  before it: mart_bioguardia_stream_landed, mart_bioguardia_stream_completeness
  and fct_bioguardia_stream_findings.

  What to rebuild comes from comparing state, not from a watermark or an
  audit table, so a missed, failed or repeated build is caught up by the next:
  - landed keeps, per clock date and stream, a fingerprint of the files it
    read (source_state) and redoes a date whose fingerprint changed;
  - completeness and findings keep a fingerprint of each day's inputs
    (day_build_id) and redo a day whose fingerprint changed.

  The statements carry table and column names, dates and file fingerprints,
  never a row value (AGENTS.md section 8).
#}

{# False when R2 cannot trust what it would read: the build found a telemetry
   Silver run that did not finish or whose checks did not pass
   (medallion_build.py telemetry_checked), or telemetry tables are missing
   (bioguardia_stream_removed). R2 then changes nothing; a first build still
   creates its tables, with no day compared. #}
{% macro bioguardia_stream_checked() -%}
  {%- if var('bioguardia_stream_checked', true) is not sameas true -%}{{ return(false) }}{%- endif -%}
  {{ return(not bioguardia_stream_removed()) }}
{%- endmacro %}

{# Whether telemetry tables are missing in a way that says nothing about what
   landed: some exist and others do not (Bronze streams and Silver has not run
   yet), or none does although the landed table holds their events. The days
   compared before stay. A --full-refresh of the three tables starts over. #}
{% macro bioguardia_stream_removed() -%}
  {%- if not execute or bioguardia_stream_ready() -%}{{ return(false) }}{%- endif -%}
  {%- set tables = bioguardia_stream_tables() -%}
  {%- if tables['found'] -%}
    {%- do log('R2: telemetry tables are missing: ' ~ tables['missing'] | join(', '), info=true) -%}
    {{ return(true) }}
  {%- endif -%}
  {%- set landed = this if model.name == 'mart_bioguardia_stream_landed' else ref('mart_bioguardia_stream_landed') -%}
  {%- if adapter.get_relation(database=landed.database, schema=landed.schema, identifier=landed.identifier) is none -%}{{ return(false) }}{%- endif -%}
  {{ return(run_query('select 1 from ' ~ landed ~ ' limit 1').rows | length > 0) }}
{%- endmacro %}

{#
  Whether every telemetry table exists. A batch-only stack (ODP-187) has none
  of them: R2 reads that as an empty stream and every day is not_streamed.
  Some without the others never reads as "nothing landed": see
  bioguardia_stream_removed.
#}
{% macro bioguardia_stream_ready() -%}
  {%- if not execute -%}{{ return(true) }}{%- endif -%}
  {{ return(bioguardia_stream_tables()['missing'] | length == 0) }}
{%- endmacro %}

{# The telemetry tables R2 reads, as {'found': [name], 'missing': [name]}. #}
{% macro bioguardia_stream_tables() -%}
  {%- set found = [] -%}
  {%- set missing = [] -%}
  {%- for relation in [
    source('silver_telemetry', 'bioguardia_telemetry__readings'),
    source('silver_telemetry', 'bioguardia_telemetry__readings_quarantine'),
    source('silver_telemetry', 'bioguardia_telemetry__health'),
    source('silver_telemetry', 'bioguardia_telemetry__health_quarantine'),
    source('bronze_telemetry', 'bioguardia_telemetry__readings'),
    source('bronze_telemetry', 'bioguardia_telemetry__health'),
    source('bronze_telemetry', 'bioguardia_telemetry__alerts'),
    source('bronze_telemetry', 'bioguardia_telemetry__gateway')
  ] -%}
    {%- set held = adapter.get_relation(database=relation.database, schema=relation.schema, identifier=relation.identifier) -%}
    {%- do (missing if held is none else found).append(relation.schema ~ '.' ~ relation.identifier) -%}
  {%- endfor -%}
  {{ return({'found': found, 'missing': missing}) }}
{%- endmacro %}

{#
  The files behind each clock date and stream, as one fingerprint: a relation
  (clock_date, stream, source_state). It reads Iceberg metadata only. The
  sequence number is the commit that wrote a file, so any rewrite of an hour
  changes it. Rows with no event time (quarantine) are the date 1970-01-01.
  Alerts are read from Bronze, where every landed id is, although Silver has
  them since ODP-203: their clock date is Bronze's event_day.
#}
{% macro bioguardia_stream_source_state() -%}
(
  {%- if bioguardia_stream_ready() %}
  select
    clock_date,
    stream,
    from_big_endian_64(xxhash64(to_utf8(array_join(array_agg(part order by part), ',')))) as source_state
  from (
    {%- for dataset in ['readings', 'readings_quarantine', 'health', 'health_quarantine'] %}
    select
      coalesce(cast(files.partition.event_hour at time zone 'UTC' as date), date '1970-01-01') as clock_date,
      '{{ dataset | replace("_quarantine", "") }}' as stream,
      concat_ws(':', '{{ dataset }}', cast(files.partition.event_hour as varchar), cast(max(files.data_sequence_number) as varchar), cast(count(*) as varchar), cast(sum(files.record_count) as varchar)) as part
    from {{ bioguardia_stream_files(source('silver_telemetry', 'bioguardia_telemetry__' ~ dataset)) }} as files
    group by files.partition.event_hour
    union all
    {%- endfor %}
    select
      files.partition.event_day,
      'alerts',
      concat_ws(':', cast(max(files.data_sequence_number) as varchar), cast(count(*) as varchar), cast(sum(files.record_count) as varchar))
    from {{ bioguardia_stream_files(source('bronze_telemetry', 'bioguardia_telemetry__alerts')) }} as files
    group by files.partition.event_day
  )
  group by clock_date, stream
  {%- else %}
  select cast(null as date) as clock_date, cast(null as varchar) as stream, cast(null as bigint) as source_state
  where false
  {%- endif %}
)
{%- endmacro %}

{% macro bioguardia_stream_files(relation) -%}
{{ adapter.quote(relation.database) }}.{{ adapter.quote(relation.schema) }}.{{ adapter.quote(relation.identifier ~ '$files') }}
{%- endmacro %}

{#
  The clock dates the landed table has to (re)read, fixed when the model
  compiles: {'dates': [iso date], 'states': [[iso date, stream, state]]}. All
  dates on a first build or full refresh. The states are read before the data,
  so a commit in between leaves an old state next to newer rows, and the next
  build reads that date again.
#}
{% macro bioguardia_stream_changes() -%}
  {%- if not execute -%}{{ return({'dates': [], 'states': []}) }}{%- endif -%}
  {%- if is_incremental() and not bioguardia_stream_checked() -%}
    {%- do log('R2: telemetry Silver is unfinished or unchecked, or its tables are gone; stream tables unchanged', info=true) -%}
    {{ return({'dates': [], 'states': []}) }}
  {%- endif -%}
  {%- set query -%}
    with landed as (
      {%- if is_incremental() %}
      select distinct clock_date, stream, source_state from {{ this }}
      {%- else %}
      select cast(null as date) as clock_date, cast(null as varchar) as stream, cast(null as bigint) as source_state
      where false
      {%- endif %}
    ),
    held as (
      select * from {{ bioguardia_stream_source_state() }}
    ),
    changed as (
      select distinct coalesce(h.clock_date, l.clock_date) as clock_date
      from held as h
      full outer join landed as l on l.clock_date = h.clock_date and l.stream = h.stream
      where h.source_state is distinct from l.source_state
    )
    select cast(c.clock_date as varchar), h.stream, cast(h.source_state as varchar)
    from changed as c
    left join held as h on h.clock_date = c.clock_date
    order by 1, 2
  {%- endset -%}
  {%- set dates = [] -%}
  {%- set states = [] -%}
  {%- for row in run_query(query).rows -%}
    {%- if row[0] not in dates -%}{%- do dates.append(row[0]) -%}{%- endif -%}
    {%- if row[1] is not none -%}{%- do states.append([row[0], row[1], row[2]]) -%}{%- endif -%}
  {%- endfor -%}
  {{ return({'dates': dates, 'states': states}) }}
{%- endmacro %}

{# The states of bioguardia_stream_changes() as a relation. #}
{% macro bioguardia_stream_state_rows(states) -%}
(
  {%- if states %}
  values
    {%- for s in states %}
    (date '{{ s[0] }}', '{{ s[1] }}', bigint '{{ s[2] }}'){% if not loop.last %},{% endif %}
    {%- endfor %}
  {%- else %}
  select cast(null as date), cast(null as varchar), cast(null as bigint) where false
  {%- endif %}
) as t (clock_date, stream, source_state)
{%- endmacro %}

{# A filter on event_hour for a list of UTC dates, as plain ranges so Trino
   prunes the hour partitions. Rows without an hour never match. #}
{% macro bioguardia_stream_hours(column, dates) -%}
  {%- if not dates -%}false
  {%- else -%}
(
    {%- for d in dates -%}
    ({{ column }} >= timestamp '{{ d }} 00:00:00 UTC' and {{ column }} < timestamp '{{ d }} 00:00:00 UTC' + interval '1' day)
    {%- if not loop.last %} or {% endif -%}
    {%- endfor -%}
)
  {%- endif -%}
{%- endmacro %}

{# Midnight UTC at the start of a date. #}
{% macro bioguardia_utc_midnight(day) -%}
with_timezone(cast({{ day }} as timestamp(6)), 'UTC')
{%- endmacro %}

{# The config of an R2 table, partitioned by its day. #}
{% macro bioguardia_stream_config(table_name, unique_key, day_column) -%}
{{ config(
    schema='bioguardia_reconciliation',
    materialized='incremental',
    incremental_strategy='replace_days',
    unique_key=unique_key,
    on_schema_change='fail',
    replace_day_column=day_column,
    properties={
      "format": "'PARQUET'",
      "location": "'" ~ gold_location('bioguardia_reconciliation', table_name) ~ "'",
      "partitioning": "ARRAY['" ~ day_column ~ "']"
    }
) }}
{%- endmacro %}

{#
  The target rows whose day is out of date although the model may return no
  row for it (SQL over dbt_internal_old): a day that left the inputs, and a
  compared day whose last finding went away.
#}
{% macro bioguardia_stream_gone() -%}
  {%- if model.name == 'mart_bioguardia_stream_landed' -%}
dbt_internal_old.clock_date not in (select clock_date from {{ bioguardia_stream_source_state() }})
  {%- elif model.name == 'mart_bioguardia_stream_completeness' -%}
dbt_internal_old.utc_date not in (
      select utc_date from {{ ref('mart_bioguardia_stream_landed') }}
      union
      select utc_date from {{ source('silver', 'bioguardia_ops__device_daily_counters') }} where utc_date is not null
    )
  {%- elif model.name == 'fct_bioguardia_stream_findings' -%}
dbt_internal_old.day_build_id not in (select day_build_id from {{ ref('mart_bioguardia_stream_completeness') }})
  {%- else -%}
    {%- do exceptions.raise_compiler_error('replace_days does not know the model ' ~ model.name) -%}
  {%- endif -%}
{%- endmacro %}

{# The incremental strategy of the R2 tables: one MERGE replaces every day the
   model returned and removes the days that are gone. Without a changed day it
   writes nothing. Every unique_key column is NOT NULL (the MERGE uses `=`). #}
{% macro get_incremental_replace_days_sql(arg_dict) -%}
  {%- if not bioguardia_stream_checked() -%}
    select 0 as telemetry_not_checked
  {%- else -%}
    {%- set day = adapter.quote(config.require('replace_day_column')) -%}
    {%- set target_scope -%}
(
    dbt_internal_old.{{ day }} in (select {{ day }} from {{ arg_dict['temp_relation'] }})
    or {{ bioguardia_stream_gone() }}
  )
    {%- endset -%}
{{ gold_replace_merge_sql(arg_dict, target_scope) }}
  {%- endif -%}
{%- endmacro %}
