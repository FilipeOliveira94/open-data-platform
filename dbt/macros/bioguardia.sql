{# Shared SQL of the BioGuardia Gold models (ODP-103). #}

{# Week of a local event day: Monday start (Trino date_trunc). #}
{% macro bioguardia_week(day_column) -%}
cast(date_trunc('week', {{ day_column }}) as date)
{%- endmacro %}

{#
  The device-day as-of join (ODP-175): the version of `dim` (the devices
  Type 2 table, ODP-174) valid at the last instant of the local -03:00 day
  `fact`.`day_column`. Versions are half-open [valid_from, valid_to), so
  the version holding the instant just before the next local midnight is
  the one with valid_from before that midnight and valid_to at or after it
  (ODP-173's as_of_join_sql rule at that instant, without an epsilon). A
  device-day takes the zone of that day's devices drop: a change dated at
  the next midnight belongs to the next day. -03:00 is the offset of
  _event_day and of the Type 2 windows (silver/drops.py LOCAL_OFFSET).
  Identifiers only: no value is ever rendered.
#}
{% macro bioguardia_device_as_of(dim, fact, day_column) -%}
{%- for name in [dim, fact, day_column] -%}
  {%- if not modules.re.fullmatch('[a-z_][a-z0-9_]{0,62}', name) -%}
    {{ exceptions.raise_compiler_error('bioguardia_device_as_of takes lower-case identifiers') }}
  {%- endif -%}
{%- endfor -%}
{%- set next_midnight = "with_timezone(cast(" ~ fact ~ "." ~ day_column ~ " + interval '1' day as timestamp(6)), '-03:00')" -%}
{{ dim }}.device_id = {{ fact }}.device_id AND {{ dim }}.valid_from < {{ next_midnight }} AND ({{ dim }}.valid_to IS NULL OR {{ dim }}.valid_to >= {{ next_midnight }})
{%- endmacro %}

{#
  Whether the devices Type 2 table lags Silver (ODP-175): true when the
  latest devices execution in `manifest` (columns "table", export_date,
  export_version) is newer, by date then version, than the Type 2
  watermark. The watermark is the writer's own (scd2.plan_table): the
  greater of the `applied` executions of bioguardia_ops.devices in
  `applied` (the silver_audit.scd2_applied columns) and the table's
  `_written_execution` values in `written`, so a run whose table commit
  landed and whose audit row was lost does not hold Gold. Execution ids
  are <date>-v<N>. False when Silver holds no devices drop. A one-row
  relation for FROM, column `behind`.
#}
{% macro bioguardia_devices_scd2_behind(manifest, applied, written) -%}
(
  with silver_latest as (
    select export_date, cast(export_version as bigint) as export_version
    from {{ manifest }}
    where "table" = 'devices'
    order by export_date desc, export_version desc
    limit 1
  ),
  executions as (
    select execution_id
    from {{ applied }}
    where source_id = 'bioguardia_ops' and dataset = 'devices' and outcome = 'applied'
    union all
    select distinct _written_execution
    from {{ written }}
    where _written_execution is not null
  ),
  applied_latest as (
    select
      cast(substr(execution_id, 1, 10) as date) as export_date,
      cast(regexp_extract(execution_id, '-v([0-9]+)$', 1) as bigint) as export_version
    from executions
    order by 1 desc, 2 desc
    limit 1
  )
  select
    s.export_date is not null
    and (
      a.export_date is null
      or a.export_date < s.export_date
      or (a.export_date = s.export_date and a.export_version < s.export_version)
    ) as behind
  from (values 1) as base (one)
  left join silver_latest as s on true
  left join applied_latest as a on true
)
{%- endmacro %}

{#
  The guard of the device marts (ODP-175): a one-row relation whose column
  `ok` is true, or whose query fails when the devices Type 2 table has not
  applied the latest devices execution Silver holds. Each device mart cross
  joins it and filters `where ready.ok`, so Trino evaluates it inside the
  model's own statement in every build path, and a failure stops the MERGE
  before it commits. The message names tables only.
#}
{% macro bioguardia_devices_scd2_ready() -%}
(
  select
    case
      when not scd2_state.behind then true
      else cast(fail('silver.bioguardia_ops__devices_scd2 has not applied the latest devices execution in Silver; run silver-scd2 before Gold') as boolean)
    end as ok
  from {{ bioguardia_devices_scd2_behind(
      source('silver', 'bioguardia_ops__export_manifest'),
      source('silver_audit', 'scd2_applied'),
      source('silver_scd2', 'bioguardia_ops__devices_scd2')
  ) }} as scd2_state
)
{%- endmacro %}

{#
  The staged quarantine findings of BioGuardia drops that describe Silver
  (ODP-149's rules per change type). The sidecars of every execution stay
  staged, so a sidecar counts only when its execution is in force:
  - a date is in force at its greatest export_version (a version 2
    supersedes all of version 1; a table it delivers clean has no
    version-2 sidecar, so the version comes from the manifest, not the
    sidecars);
  - append and change tables: every date, at that version;
  - snapshot tables: only the latest date that delivered the table, as
    Silver holds that snapshot alone;
  - export_manifest: every date, at that version.
  The change type is the manifest's own. The sidecar key is
  quarantine/<source>/<dataset>/dt=D/execution_id=D-vN/… (ingestion/paths.py).
  Callers pass source('gold_staging', 'quarantine_findings') so the selection
  test still reads their dataset filter. A relation for FROM, with the staged
  columns.
#}
{% macro bioguardia_quarantine_in_force(staged) -%}
(
  with manifest as (
    select 'bioguardia_ops' as source_id, "table" as dataset, change_type, export_date, export_version
    from {{ source('silver', 'bioguardia_ops__export_manifest') }}
    union all
    select 'bioguardia_finance', "table", change_type, export_date, export_version
    from {{ source('silver', 'bioguardia_finance__export_manifest') }}
  ),
  date_version as (
    select source_id, export_date, max(export_version) as export_version
    from manifest
    group by source_id, export_date
  ),
  delivered as (
    select m.source_id, m.dataset, m.change_type, m.export_date, m.export_version,
      max(m.export_date) over (partition by m.source_id, m.dataset) as latest_date
    from manifest as m
    inner join date_version as d
      on d.source_id = m.source_id
      and d.export_date = m.export_date
      and d.export_version = m.export_version
  ),
  in_force as (
    select source_id, dataset, export_date, export_version
    from delivered
    where change_type <> 'snapshot' or export_date = latest_date
    union all
    select source_id, 'export_manifest', export_date, export_version
    from date_version
  )
  select q.*
  from {{ staged }} as q
  inner join in_force as f
    on f.source_id = q.source_id
    and f.dataset = q.dataset
    and cast(f.export_date as varchar) = regexp_extract(q.quarantine_object_key, '/dt=([0-9-]+)/', 1)
    and cast(f.export_version as bigint) = cast(regexp_extract(q.quarantine_object_key, '/execution_id=[0-9-]+-v([0-9]+)/', 1) as bigint)
)
{%- endmacro %}

{#
  A condition: no staged finding names this field of this row (ODP-158, any
  field since ODP-188). A value that landing already reported as a contract
  violation is not a business anomaly too. One without that violation is: the
  row was flagged for another field, landing and Silver read the value
  differently, or the drop landed before landing checked it. It then stays an
  event_time_unparsed or survival_pct_out_of_range finding. ``row`` has
  source_dataset, field, raw_object_key and record_index; ``staged`` is a
  relation of staged findings in force. A sidecar's key is its object's, under
  quarantine/ instead of raw/.
#}
{% macro bioguardia_field_unreported(row, staged) -%}
not exists (
  select 1
  from {{ staged }} as q
  where q.source_dataset = {{ row }}.source_dataset
    and q.field_name = {{ row }}.field
    and cast(q.record_index as varchar) = cast({{ row }}.record_index as varchar)
    and q.quarantine_object_key = regexp_replace({{ row }}.raw_object_key, '^raw/', 'quarantine/') || '.jsonl'
)
{%- endmacro %}

{#
  Reconciliation reference of event_time_unparsed: the rows without an event
  day that no staged finding on their event field reports. ``tables`` lists
  (dataset, event field).
#}
{% macro bioguardia_unreported_event_times(tables) -%}
{%- set checks = [] -%}
{%- for dataset, field in tables %}{% set _ = checks.append((dataset, field, 's._event_day is null')) %}{% endfor -%}
{{ bioguardia_unreported_values(checks) }}
{%- endmacro %}

{#
  Reconciliation reference of the anomalies a contract violation replaces: the
  rows that meet a condition minus those with a staged finding in force on the
  field, joined on the object path shared by both keys. ``checks`` lists
  (dataset, field, condition on the Silver row ``s``).
#}
{% macro bioguardia_unreported_values(checks) -%}
select
{%- for dataset, field, condition in checks %}
  {% if not loop.first %}+ {% endif %}(
    select count(*)
    from {{ source('silver', 'bioguardia_ops__' ~ dataset) }} as s
    left join {{ bioguardia_quarantine_in_force(source('gold_staging', 'quarantine_findings')) }} as q
      on q.source_id = 'bioguardia_ops'
      and q.dataset = '{{ dataset }}'
      and q.field_name = '{{ field }}'
      and cast(q.record_index as varchar) = cast(s.record_index as varchar)
      and regexp_extract(q.quarantine_object_key, '^quarantine/(.*)[.]jsonl$', 1) = regexp_extract(s.raw_object_key, '^raw/(.*)$', 1)
    where {{ condition }} and q.source_id is null
  )
{%- endfor %}
{%- endmacro %}

{#
  Soil samples for carbon (ODP-157): each sample at its greatest
  result_version (a correction replaces the first result), with
  organic_carbon (%) and bulk_density (g/cm3) read from the analytes JSON
  string, and soil_carbon_mg_ha = organic_carbon x bulk_density x 30 cm
  (Mg C/ha, exact decimal). A malformed array or value reads as NULL, never
  fails the build; a sample missing either analyte has a NULL carbon and is
  a soil_analyte_missing finding. A relation for FROM.
#}
{% macro bioguardia_soil_samples(soil) -%}
(
  with latest as (
    select sample_id, result_version, zone_id, _event_day, analytes
    from (
      select
        s.sample_id, s.result_version, s.zone_id, s._event_day, s.analytes,
        row_number() over (partition by s.sample_id order by s.result_version desc) as version_rank
      from {{ soil }} as s
    ) as ranked
    where version_rank = 1
  ),
  measured as (
    select
      l.sample_id,
      l.result_version,
      coalesce(l.zone_id, 'unknown') as zone_id,
      l._event_day,
      max(case when a.analyte = 'organic_carbon' then try_cast(a.value as decimal(18, 6)) end) as organic_carbon_pct,
      max(case when a.analyte = 'bulk_density' then try_cast(a.value as decimal(18, 6)) end) as bulk_density_g_cm3
    from latest as l
    left join unnest(
      coalesce(
        try(cast(json_parse(l.analytes) as array(row(analyte varchar, value varchar)))),
        cast(array[] as array(row(analyte varchar, value varchar)))
      )
    ) as a (analyte, value) on true
    group by l.sample_id, l.result_version, coalesce(l.zone_id, 'unknown'), l._event_day
  )
  select
    sample_id, result_version, zone_id, _event_day, organic_carbon_pct, bulk_density_g_cm3,
    organic_carbon_pct * bulk_density_g_cm3 * 30 as soil_carbon_mg_ha
  from measured
)
{%- endmacro %}

{#
  The animal detections inside camera_trap_images.detections (a JSON array of
  {label, species_id, count, ...}), for a CROSS JOIN: columns label,
  species_id, individuals. Images with people never reach this: callers
  filter `not is_human` first (Gold boundary).
#}
{% macro bioguardia_camera_detections(json_column) -%}
unnest(
  cast(json_parse({{ json_column }}) as array(row(label varchar, species_id varchar, "count" bigint)))
) as camera_detection (label, species_id, individuals)
{%- endmacro %}
