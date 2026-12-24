{{ config(
    schema='bioguardia_shared',
    materialized='incremental',
    incremental_strategy='replace_loaded_days',
    unique_key=['source_id', 'export_date'],
    on_schema_change='fail',
    properties={
      "format": "'PARQUET'",
      "location": "'" ~ gold_location('bioguardia_shared', 'mart_bioguardia_export_days') ~ "'"
    }
) }}

-- The record of loaded days that readers use (ODP-201): a copy of
-- gold_bioguardia_export_days, written after every model behind a BioGuardia
-- metric. When one of them or one of its tests fails, dbt skips this model, so
-- the record keeps the days of the last good build and never names a day the
-- marts do not have.
--
-- A build that holds a telemetry mart back ends green without the new days in
-- that mart (ODP-204). The calendar says so in telemetry_held, and the record
-- then keeps its own rows: no new day, and none dropped. The flag stays with
-- the calendar's days until a build writes the calendar and those marts again.
--
-- Each depends_on line is a model with a semantic model. A new one adds its
-- line here; tests/unit/lakehouse/test_bioguardia_semantic_layer.py fails
-- without it. A mart that needs the days reads gold_bioguardia_export_days:
-- reading this table would be a cycle.
-- depends_on: {{ ref('dim_bioguardia_species') }}
-- depends_on: {{ ref('dim_bioguardia_zones') }}
-- depends_on: {{ ref('mart_bioguardia_alert_response') }}
-- depends_on: {{ ref('mart_bioguardia_camera_effort') }}
-- depends_on: {{ ref('mart_bioguardia_camera_occupancy') }}
-- depends_on: {{ ref('mart_bioguardia_carbon_stock') }}
-- depends_on: {{ ref('mart_bioguardia_enforcement_outcomes') }}
-- depends_on: {{ ref('mart_bioguardia_fire_detection') }}
-- depends_on: {{ ref('mart_bioguardia_incident_lifecycle') }}
-- depends_on: {{ ref('mart_bioguardia_patrol_coverage') }}
-- depends_on: {{ ref('mart_bioguardia_planting_survival') }}
-- depends_on: {{ ref('mart_bioguardia_river_gauge_hours') }}
-- depends_on: {{ ref('mart_bioguardia_soil_drought') }}
-- depends_on: {{ ref('mart_bioguardia_species_activity') }}
-- depends_on: {{ ref('mart_bioguardia_zone_diversity') }}
-- depends_on: {{ ref('mart_bioguardia_zone_fire_risk') }}
select
  source_id,
  export_date,
  drop_landed,
  export_version,
  tables_in_drop,
  tables_landed,
  rows_landed
from {{ ref('gold_bioguardia_export_days') }}
where not telemetry_held
{%- if is_incremental() %}
union all
select
  source_id,
  export_date,
  drop_landed,
  export_version,
  tables_in_drop,
  tables_landed,
  rows_landed
from {{ this }}
where exists (select 1 from {{ ref('gold_bioguardia_export_days') }} as calendar where calendar.telemetry_held)
{%- endif %}
