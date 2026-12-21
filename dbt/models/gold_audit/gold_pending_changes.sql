{#
  Changed Silver event days each incremental Gold model has not applied yet
  (ODP-103, macros/gold_incremental.sql). Rebuilt at the start of every build
  that selects an incremental model, and fixed while it runs.

  Each depends_on line below is a Silver table some replace_periods model
  reads, so the per-source selection of `dbt-build` (ODP-147) reaches this
  model whenever it reaches an incremental model. A change to a driver makes
  rows pending; a change to another table it reads (patrols) builds this
  model with nothing new pending, so the incremental models change nothing.
  The device marts read the devices Type 2 table (source silver_scd2,
  ODP-175), which no Gold mark selects: a Type 2 run changes versions only
  inside its window (from the end of the previous applied devices date to
  the end of its own), and the refresh applies a day's devices drop with
  that day's detections. A late devices drop or a version 2 of an applied
  date leaves built device-days on their old zone until a rebuild
  (docs/architecture/gold-layer.md).
  tests/unit/lakehouse/test_gold_incremental.py checks that every driver in
  meta.gold_drivers, and every Silver table an incremental model reads, has
  its line here.
#}
-- depends_on: {{ source('silver', 'bioguardia_ops__acoustic_detections') }}
-- depends_on: {{ source('silver', 'bioguardia_ops__camera_trap_images') }}
-- depends_on: {{ source('silver', 'bioguardia_ops__patrol_track_points') }}
-- depends_on: {{ source('silver', 'bioguardia_ops__export_manifest') }}
-- depends_on: {{ source('silver', 'bioguardia_finance__export_manifest') }}
-- depends_on: {{ source('silver', 'bioguardia_ops__patrols') }}
{{ config(
    schema='gold_audit',
    pre_hook=["{{ gold_create_applied_log() }}"],
    properties={
      "format": "'PARQUET'",
      "location": "'" ~ gold_location('gold_audit', 'gold_pending_changes') ~ "'"
    }
) }}

with drivers as (
  {{ gold_drivers_sql() }}
)

select
  d.model_name,
  c.run_label,
  c.source_id,
  c.dataset,
  c.scope,
  c.event_day
from {{ source('silver_audit', 'changed_days') }} as c
inner join drivers as d
  on c.source_id = d.source_id
  and c.dataset = d.dataset
where not exists (
  select 1
  from {{ source('gold_audit', 'gold_applied_changes') }} as a
  where a.model_name = d.model_name
    and a.run_label = c.run_label
    and a.source_id = c.source_id
    and a.dataset = c.dataset
    and a.scope = c.scope
    and a.event_day is not distinct from c.event_day
)
