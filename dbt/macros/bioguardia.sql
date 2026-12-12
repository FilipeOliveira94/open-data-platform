{# Shared SQL of the BioGuardia Gold models (ODP-103). #}

{# Week of a local event day: Monday start (Trino date_trunc). #}
{% macro bioguardia_week(day_column) -%}
cast(date_trunc('week', {{ day_column }}) as date)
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
