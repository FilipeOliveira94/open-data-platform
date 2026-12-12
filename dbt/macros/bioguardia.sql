{# Shared SQL of the BioGuardia Gold models (ODP-103). #}

{# Week of a local event day: Monday start (Trino date_trunc). #}
{% macro bioguardia_week(day_column) -%}
cast(date_trunc('week', {{ day_column }}) as date)
{%- endmacro %}

{#
  The staged quarantine findings of BioGuardia drops that describe Silver.
  A version 2 of a date supersedes all of version 1 in Silver (ODP-149), but
  the sidecars of both versions stay staged, and a table that version 2
  delivers clean has no version-2 sidecar at all. So the version in force is
  the Silver export manifest's (greatest export_version of the date), and a
  sidecar counts only when its date and version match it. The sidecar key is
  quarantine/<source>/<dataset>/dt=D/execution_id=D-vN/… (ingestion/paths.py).
  Callers pass source('gold_staging', 'quarantine_findings') so the selection
  test still reads their dataset filter. A relation for FROM, with the staged
  columns.
#}
{% macro bioguardia_quarantine_in_force(staged) -%}
(
  select q.*
  from {{ staged }} as q
  inner join (
    select 'bioguardia_ops' as source_id, export_date, max(export_version) as export_version
    from {{ source('silver', 'bioguardia_ops__export_manifest') }}
    group by export_date
    union all
    select 'bioguardia_finance', export_date, max(export_version)
    from {{ source('silver', 'bioguardia_finance__export_manifest') }}
    group by export_date
  ) as in_force
    on in_force.source_id = q.source_id
    and cast(in_force.export_date as varchar) = regexp_extract(q.quarantine_object_key, '/dt=([0-9-]+)/', 1)
    and cast(in_force.export_version as bigint) = cast(regexp_extract(q.quarantine_object_key, '/execution_id=[0-9-]+-v([0-9]+)/', 1) as bigint)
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
