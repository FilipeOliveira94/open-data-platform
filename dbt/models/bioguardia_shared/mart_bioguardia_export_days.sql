{{ gold_table_config('bioguardia_shared', 'mart_bioguardia_export_days') }}

-- The record of loaded days that readers use (ODP-201): a copy of
-- gold_bioguardia_export_days, written after every model behind a BioGuardia
-- metric. When one of them or one of its tests fails, dbt skips this model, so
-- the record keeps the days of the last good build and never names a day the
-- marts do not have.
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
