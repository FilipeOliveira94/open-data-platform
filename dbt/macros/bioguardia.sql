{# Shared SQL of the BioGuardia Gold models (ODP-103). #}

{# Week of a local event day: Monday start (Trino date_trunc). #}
{% macro bioguardia_week(day_column) -%}
cast(date_trunc('week', {{ day_column }}) as date)
{%- endmacro %}

{#
  The animal detections inside camera_trap_images.detections (a JSON array of
  {label, species_id, count, ...}), for a CROSS JOIN: columns label,
  species_id, individuals. Images with people never reach this: callers
  filter `not is_human` first (Gold boundary).
#}
{#
  The staged quarantine findings of BioGuardia drops that describe Silver:
  a version 2 of a date supersedes all of version 1 in Silver (ODP-149), so
  only the sidecars of each (source, dataset, date)'s greatest version count.
  The sidecar key is quarantine/<source>/<dataset>/dt=D/execution_id=D-vN/…
  (ingestion/bioguardia/landing.py). A relation for FROM, with the staged
  columns; callers pass source('gold_staging', 'quarantine_findings') so the
  selection test still reads their dataset filter.
#}
{% macro bioguardia_quarantine_in_force(staged) -%}
(
  select *
  from (
    select
      q.*,
      max(cast(regexp_extract(q.quarantine_object_key, '/execution_id=[0-9-]+-v([0-9]+)/', 1) as integer))
        over (partition by q.source_id, q.dataset, regexp_extract(q.quarantine_object_key, '/dt=([0-9-]+)/', 1)) as in_force_version,
      cast(regexp_extract(q.quarantine_object_key, '/execution_id=[0-9-]+-v([0-9]+)/', 1) as integer) as drop_version
    from {{ staged }} as q
    where q.source_id in ('bioguardia_ops', 'bioguardia_finance')
  ) as versioned
  where drop_version = in_force_version
)
{%- endmacro %}

{% macro bioguardia_camera_detections(json_column) -%}
unnest(
  cast(json_parse({{ json_column }}) as array(row(label varchar, species_id varchar, "count" bigint)))
) as camera_detection (label, species_id, individuals)
{%- endmacro %}
