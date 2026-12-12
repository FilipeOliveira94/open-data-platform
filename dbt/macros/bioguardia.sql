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
{% macro bioguardia_camera_detections(json_column) -%}
unnest(
  cast(json_parse({{ json_column }}) as array(row(label varchar, species_id varchar, "count" bigint)))
) as camera_detection (label, species_id, individuals)
{%- endmacro %}
