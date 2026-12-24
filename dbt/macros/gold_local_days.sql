{#
  Telemetry marts by local day (ODP-204, ODP-102): incremental strategy
  replace_local_days.

  A local (-03:00) day of a mart is a function of its input files, so each row
  keeps day_build_id, a fingerprint of those files. A build compares the
  fingerprints of the mart with the ones of the inputs, reads the days that
  differ and replaces them with one MERGE. There is no watermark: a missed,
  failed or late build is caught up by the next one.

  A model (event_day is its partition and part of unique_key):

    {{ gold_local_days_config('<schema>', '<table>', ['<key>', 'event_day']) }}
    -- depends_on: {{ ref('gold_bioguardia_export_days') }}
    {%- set changes = gold_local_day_changes(telemetry=['alerts'], ...) %}
    {{ gold_local_days_marker(changes) }}
    with days as (select * from {{ gold_local_day_rows(changes) }}), ...
    where {{ gold_local_hours('event_hour', changes['days']) }}

  and joins `days` (event_day, day_build_id, provisional) to every row it
  returns. A changed day for which it returns no row loses its rows.

  Fingerprints come from Iceberg metadata, read before the data: a commit in
  between leaves an old fingerprint next to newer rows, and the next build
  reads that day again. A changed rule or dbt var changes no file: it needs
  --full-refresh. The statements carry names, dates and fingerprints, never a
  row value (AGENTS.md section 8).
#}

{% macro gold_local_days_config(schema_name, table_name, unique_key) -%}
{{ config(
    schema=schema_name,
    materialized='incremental',
    incremental_strategy='replace_local_days',
    unique_key=unique_key,
    on_schema_change='fail',
    properties={
      "format": "'PARQUET'",
      "location": "'" ~ gold_location(schema_name, table_name) ~ "'",
      "partitioning": "ARRAY['event_day']"
    }
) }}
{%- endmacro %}

{# One row per group of files of a partition: the last commit that wrote it,
   its files and its rows. #}
{% macro _gold_file_parts(relation, day, partition, label) -%}
    select
      {{ day }} as event_day,
      concat_ws(':', '{{ label }}', cast({{ partition }} as varchar), cast(max(files.data_sequence_number) as varchar), cast(count(*) as varchar), cast(sum(files.record_count) as varchar)) as part
    from {{ adapter.quote(relation.database) }}.{{ adapter.quote(relation.schema) }}.{{ adapter.quote(relation.identifier ~ '$files') }} as files
    where {{ partition }} is not null
    group by {{ partition }}
{%- endmacro %}

{#
  The current fingerprint of each local day with an input file, from the
  first landed ops export date on: a relation (event_day, day_build_id,
  provisional).
    telemetry         telemetry Silver tables, by event_hour; left out while
                      they may not be read
    daily             Silver batch tables of the ops source, by _event_day
    provisional_days  true keeps the days after the last landed drop, with
                      provisional = true; false leaves them out
    zones_of          a device type whose as-of zones (ODP-175) the model
                      takes from the devices Type 2 table: moving one of those
                      devices changes the day
#}
{% macro gold_local_day_state(telemetry=[], daily=[], provisional_days=false, zones_of=none) -%}
{%- set inputs = [] -%}
{%- if telemetry and bioguardia_telemetry_readable() -%}
  {%- for name in telemetry -%}
    {%- do inputs.append(_gold_file_parts(source('silver_telemetry_marts', 'bioguardia_telemetry__' ~ name), "cast(files.partition.event_hour at time zone '-03:00' as date)", 'files.partition.event_hour', name)) -%}
  {%- endfor -%}
{%- endif -%}
{%- for name in daily -%}
  {%- do inputs.append(_gold_file_parts(source('silver', 'bioguardia_ops__' ~ name), 'files.partition._event_day', 'files.partition._event_day', name)) -%}
{%- endfor -%}
{%- if not inputs -%}
  {%- do inputs.append('select cast(null as date) as event_day, cast(null as varchar) as part where false') -%}
{%- endif -%}
{{ gold_local_day_fingerprints(
    '(' ~ inputs | join('\n    union all\n') ~ ')',
    ref('gold_bioguardia_export_days'),
    source('silver_scd2', 'bioguardia_ops__devices_scd2'),
    provisional_days,
    zones_of
) }}
{%- endmacro %}

{# The rules of gold_local_day_state over given relations: `parts` (event_day,
   part), the calendar of drops and the devices Type 2 table. Its positive
   control is dbt/tests/controls/local_days_follow_files_drops_and_zones.sql. #}
{% macro gold_local_day_fingerprints(parts, calendar, devices_scd2, provisional_days, zones_of) -%}
(
  with drops as (
    select export_date, drop_landed
    from {{ calendar }}
    where source_id = 'bioguardia_ops'
  ),
  bounds as (
    select min(export_date) as first_day, max(export_date) as last_day
    from drops
    where drop_landed
  ),
  days as (
    select
      p.event_day,
      p.event_day > b.last_day as provisional,
      case when p.event_day > b.last_day then 'provisional' when r.drop_landed then 'landed' else 'missing' end as drop_status,
      p.files
    from (
      select event_day, xxhash64(to_utf8(array_join(array_agg(part order by part), ','))) as files
      from {{ parts }} as file_parts
      group by event_day
    ) as p
    cross join bounds as b
    left join drops as r on r.export_date = p.event_day
    where p.event_day >= b.first_day
      {%- if not provisional_days %}
      and p.event_day <= b.last_day
      {%- endif %}
  )
  {%- if zones_of %},
  devices as (
    select distinct device_id
    from {{ devices_scd2 }} as versions
    where device_type = '{{ zones_of }}'
  ),
  device_days as (
    select d.event_day, v.device_id
    from days as d
    cross join devices as v
  ),
  zones as (
    select f.event_day, checksum(cast(row(f.device_id, s.zone_id) as row(a varchar, b varchar))) as zones
    from device_days as f
    inner join {{ devices_scd2 }} as s
      on {{ bioguardia_device_as_of('s', 'f', 'event_day') }}
    group by f.event_day
  )
  {%- endif %}
  select
    d.event_day,
    to_hex(xxhash64(to_utf8(concat_ws('|', d.drop_status, to_hex(d.files), {{ "coalesce(to_hex(z.zones), '-')" if zones_of else "'-'" }})))) as day_build_id,
    d.provisional
  from days as d
  {%- if zones_of %}
  left join zones as z on z.event_day = d.event_day
  {%- endif %}
)
{%- endmacro %}

{#
  The days the current model has to (re)build, fixed when it compiles:
  {'days': [iso date], 'states': [[iso date, day_build_id, provisional]]}.
  A day that left the inputs is in `days` alone. Every day on a first build
  or full refresh; none while the mart is held (bioguardia_telemetry_held).
#}
{% macro gold_local_day_changes(telemetry=[], daily=[], provisional_days=false, zones_of=none) -%}
  {%- if not execute or bioguardia_telemetry_held() -%}{{ return({'days': [], 'states': []}) }}{%- endif -%}
  {%- set query -%}
    with inputs as (
      select * from {{ gold_local_day_state(telemetry, daily, provisional_days, zones_of) }}
    ),
    built as (
      {%- if is_incremental() %}
      select distinct event_day, day_build_id from {{ this }}
      {%- else %}
      select cast(null as date) as event_day, cast(null as varchar) as day_build_id where false
      {%- endif %}
    )
    select
      cast(coalesce(i.event_day, b.event_day) as varchar),
      i.day_build_id,
      cast(i.provisional as varchar)
    from inputs as i
    full outer join built as b on b.event_day = i.event_day and b.day_build_id = i.day_build_id
    where i.event_day is null or b.event_day is null
    order by 1, 2
  {%- endset -%}
  {%- set days = [] -%}
  {%- set states = [] -%}
  {%- for row in run_query(query).rows -%}
    {%- if row[0] not in days -%}{%- do days.append(row[0]) -%}{%- endif -%}
    {%- if row[1] is not none -%}{%- do states.append([row[0], row[1], row[2]]) -%}{%- endif -%}
  {%- endfor -%}
  {%- do log(model.name ~ ': ' ~ days | length ~ ' local days to build', info=true) -%}
  {{ return({'days': days, 'states': states}) }}
{%- endmacro %}

{# The states of gold_local_day_changes() as a relation. #}
{% macro gold_local_day_rows(changes) -%}
(
  {%- if changes['states'] %}
  values
    {%- for s in changes['states'] %}
    (date '{{ s[0] }}', cast('{{ s[1] }}' as varchar), {{ s[2] }}){% if not loop.last %},{% endif %}
    {%- endfor %}
  {%- else %}
  select cast(null as date), cast(null as varchar), cast(null as boolean) where false
  {%- endif %}
) as local_days (event_day, day_build_id, provisional)
{%- endmacro %}

{# A filter on a UTC hour column for a list of local days, as plain ranges so
   Trino prunes the hour partitions. Days in a row are one range: a full
   refresh of a year is one comparison, not 365. #}
{% macro gold_local_hours(column, days) -%}
  {%- set ranges = [] -%}
  {%- for d in days | unique | sort -%}
    {%- set next = (modules.datetime.date.fromisoformat(d) + modules.datetime.timedelta(days=1)).isoformat() -%}
    {%- set first = ranges.pop()[0] if ranges and ranges[-1][1] == d else d -%}
    {%- do ranges.append([first, next]) -%}
  {%- endfor -%}
  {%- if not ranges -%}false
  {%- else -%}
(
    {%- for first, next in ranges -%}
    ({{ column }} >= timestamp '{{ first }} 00:00:00 -03:00' and {{ column }} < timestamp '{{ next }} 00:00:00 -03:00')
    {%- if not loop.last %} or {% endif -%}
    {%- endfor -%}
)
  {%- endif -%}
{%- endmacro %}

{# The days the model read, as one SQL comment that the strategy reads back.
   Asking for the changes a second time could name a day that changed since,
   and the MERGE would delete its rows without new ones. #}
{% macro gold_local_days_marker(changes) %}
-- replace_local_days:{% for d in changes['days'] %} {{ d }}{% endfor %}

{% endmacro %}

{% macro gold_local_days_of(compiled_sql) -%}
  {%- set found = modules.re.findall('(?m)^-- replace_local_days:((?: [0-9]{4}-[0-9]{2}-[0-9]{2})*)$', compiled_sql) -%}
  {%- if found | length != 1 -%}
    {%- do exceptions.raise_compiler_error('replace_local_days needs one gold_local_days_marker in ' ~ model.name) -%}
  {%- endif -%}
  {{ return(found[0].split()) }}
{%- endmacro %}

{# One MERGE replaces the days the model read; no other day is touched. Every
   unique_key column is NOT NULL (the MERGE uses `=`). #}
{% macro get_incremental_replace_local_days_sql(arg_dict) -%}
  {%- set days = gold_local_days_of(model.compiled_code) -%}
  {%- if not days -%}
    select 0 as nothing_changed
  {%- else -%}
{{ gold_replace_merge_sql(arg_dict, _gold_in_dates('dbt_internal_old.' ~ adapter.quote('event_day'), days)) }}
  {%- endif -%}
{%- endmacro %}
