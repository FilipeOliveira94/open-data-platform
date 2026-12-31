# BioGuardia semantic layer

The BioGuardia Gold metrics are dbt `semantic_models` and `metrics` ([ODP-140](https://github.com/FilipeOliveira94/open-data-platform/issues/140)), in a `semantic.yml` next to the marts they describe under `dbt/models/bioguardia_*/`. Every Gold build publishes them in `semantic_manifest.json` ([dbt artifacts](dbt-artifacts.md)), and `governed-metrics-mcp` answers metric questions from those definitions. A metric is a published number (`hi:published-numbers`).

## Rules for a metric

- A measure is defined only where the mart column adds up over every dimension its semantic model exposes. A column that does not (a distinct count, an index, a percentage, a value repeated across rows) becomes a ratio of two additive sums, an average with a description that says what it averages, or nothing.
- Every column a semantic model or metric reads, including `expr` and metric filters, is a declared `column_types` column of its model and is allowed by the Gold boundary (`docs/BIOGUARDIA.md`). An `expr` holds column names, SQL words and literals only.
- Every metric has a `description` and `config.meta.grain`: the mart grain and the grouping it is valid at. When a sum is only meaningful grouped by a dimension (method, species, check_day), both say so.
- A maximum may be a measure: the maximum of a group's maximums is the group's maximum, whatever the grouping. Its description says it is not a sum.
- A mart with `provisional` rows (days after the last landed drop, ODP-204) has `provisional = false` in the filter of each of its metrics. A unit test requires it.
- The time dimension is the mart's own time column at its grain (`agg_time_dimension`).
- Reconciliation marts (`bioguardia_reconciliation`) and the `fct_*_quality_findings` tables are control tables with no semantic model.

## Semantic models

| Semantic model | Mart | Grain | Time dimension | Entities |
| --- | --- | --- | --- | --- |
| `bioguardia_species_activity` | `mart_bioguardia_species_activity` | zone, ISO week, method, species | `week_start` (week) | zone, species |
| `bioguardia_zone_diversity` | `mart_bioguardia_zone_diversity` | zone, ISO week, method | `week_start` (week) | zone |
| `bioguardia_camera_effort` | `mart_bioguardia_camera_effort` | zone, ISO week | `week_start` (week) | zone |
| `bioguardia_camera_occupancy` | `mart_bioguardia_camera_occupancy` | zone, ISO week, species | `week_start` (week) | zone, species |
| `bioguardia_patrol_coverage` | `mart_bioguardia_patrol_coverage` | zone, local hour | `hour_start` (hour) | zone |
| `bioguardia_export_days` | `mart_bioguardia_export_days` | source, export date | `export_date` (day) | none |
| `bioguardia_alert_response` | `mart_bioguardia_alert_response` | alert | `detected_on` (day) | alert, incident, zone |
| `bioguardia_incident_lifecycle` | `mart_bioguardia_incident_lifecycle` | incident | `reported_day` (day) | incident, zone |
| `bioguardia_enforcement_outcomes` | `mart_bioguardia_enforcement_outcomes` | reserve, month, infraction type, offender type, status | `issued_month` (month) | none |
| `bioguardia_planting_survival` | `mart_bioguardia_planting_survival` | zone, species, planting month, check_day | `planted_month` (month) | zone, species |
| `bioguardia_carbon_stock` | `mart_bioguardia_carbon_stock` | zone, month | `month_start` (month) | zone |
| `bioguardia_river_gauge_hours` | `mart_bioguardia_river_gauge_hours` | gauge, local hour | `hour_start` (hour) | zone |
| `bioguardia_soil_drought` | `mart_bioguardia_soil_drought` | zone, local day | `event_day` (day) | zone |
| `bioguardia_fire_detection` | `mart_bioguardia_fire_detection` | fire | `first_signal_day` (day) | fire (primary), zone |
| `bioguardia_zone_fire_risk` | `mart_bioguardia_zone_fire_risk` | zone, local day | `event_day` (day) | zone |
| `bioguardia_zones` | `dim_bioguardia_zones` | zone | none | zone (primary) |
| `bioguardia_species` | `dim_bioguardia_species` | species | none | species (primary) |

The two dimension models carry no measure. A mart with a `zone` or `species` entity groups by their attributes (`zone__reserve_id`, `zone__uf`, `species__taxon_group`, ...); `alert_response` groups by `incident__status` through the incident entity. A mart row with zone `unknown` or NULL gets NULL attributes.

## Metrics that need care

The full list, with descriptions, is in the YAML and in `EXPECTED_METRICS` of `tests/unit/lakehouse/test_bioguardia_semantic_layer.py` (45 metrics). Only `simple` and `ratio` metrics are used; the unit check refuses other types until it reads their expressions.

| Metric | Aggregation | Read it as |
| --- | --- | --- |
| `bioguardia_acoustic_detections`, `bioguardia_camera_trap_detections`, `bioguardia_camera_trap_individuals` | sum, filtered to one method | Acoustic segments and camera images are different units, so there is no detection total over both methods |
| `bioguardia_species_richness` | distinct species | Valid at any grouping; by zone, week and method it equals the zone_diversity column |
| `bioguardia_mean_weekly_shannon_index` | average | The mean of weekly per-zone-method values, not the index of pooled detections (Filipe, 2026-12-15) |
| `bioguardia_naive_occupancy` and its two inputs | ratio of sums | Group by species; the denominator repeats per species row. The mart has no row with 0 camera-days, so no group divides by 0 ([ODP-166](https://github.com/FilipeOliveira94/open-data-platform/issues/166)) |
| `bioguardia_seedling_survival_30d`, `_90d`, `_365d` | ratio of sums, filtered to one check_day | Fraction 0 to 1; `bioguardia_seedlings_checked` and `bioguardia_surviving_seedlings` need a check_day grouping or filter |
| `bioguardia_agb_carbon_stock_mg`, `_soil_`, `_total_` | semi-additive, filtered to measured months | Latest measured month per zone in the period, summed across zones, with no age limit (Filipe, 2026-12-22). See [Carbon stock at the latest measured month](#carbon-stock-at-the-latest-measured-month) |
| `bioguardia_patrolled_zone_hours` | count of zone-hours | Not a count of patrols: Gold keeps no patrol id |
| `bioguardia_fines_brl` | exact decimal sum | Fines issued after reduction, not fines paid |
| `bioguardia_mean_alert_lead_over_report_minutes`, `_over_hotspot_` | average over fires | Only the fires that have both signals; negative when the alert came second. Read it with `bioguardia_fires` by `fire__sensor_status`, which shows the fires no sensor alerted on |
| `bioguardia_high_fire_risk_zone_days` | count of zone-days | A signal that was not observed does not count, so few high days can also mean few sensors. Not the zone's monthly `fire_risk_class` |
| `bioguardia_max_river_level_cm` | maximum | The highest calibrated level of any gauge in the group. Gauges have different usual levels, so follow one gauge (`river_gauge_hour__device_id`) or zone over time |
| `bioguardia_flood_alerts` | sum | High and critical alerts together. A flood that turns critical counts once in each type |
| `bioguardia_drought_zone_days` | count of zone-days | Zone-days in moderate drought or worse. A zone-day without a moisture value is not counted, so compare it with the zone-days that have a level |

Left out because they do not add up: `cameras_active`, `device_count`, `active_days`, `patrol_count`, `days_landed`, the planting counts (repeated on each check_day row), the carbon densities, the mean and minimum river level and the drought index.

### Carbon stock at the latest measured month

`non_additive_dimension` with `window_choice: max` picks each zone's latest row, even when its value is NULL. Each carbon stock metric therefore filters on a dimension of its own column (`agb_measured`, `soil_measured`, `total_measured`: the column `is not null`). MetricFlow 0.213.0 applies the period and the metric filter before it picks the month, so the pick skips unmeasured months ([ODP-190](https://github.com/FilipeOliveira94/open-data-platform/issues/190)). A unit test requires that filter on every metric whose measure is semi-additive.

- A month counts as measured for the total only when it has both parts. The three metrics can take a zone's value from different months, so the above-ground and soil metrics need not add up to the total.
- A zone last measured at the start of a long period counts in full.
- Grouped by month, each month returns its own values. A month where no zone was measured has no row.
- A zone with no measured month in the period adds nothing. To find it, group by `zone` and add `bioguardia_canopy_surveys` or `bioguardia_soil_samples` to the query: such a zone has its count beside a NULL stock. Grouped by zone alone, it has no row. A zone with no survey and no sample in the period is in neither result, because the mart has no row for it.

## The as-of day

To know which day the metrics are loaded to, read `bioguardia_shared.mart_bioguardia_export_days` or the metric `bioguardia_export_days_landed`, grouped by `metric_time__day` and `export_day__source_id`. The as-of day of a source is its last date with `drop_landed` true (the metric is 1), and a date before it with `drop_landed` false (the metric is 0) is a gap: that drop failed, and Gold does not fill it.

A Gold build writes this table last, after every model with a semantic model, so it never names a day a metric does not have yet, during a build or after one that failed ([record of loaded days](gold-layer.md#record-of-loaded-days-odp-201)). It says that the marts were built with that day's drop, not that every source of the day is complete.

## Time spines

`bioguardia_time_spine_day` (2015-01-01 to 2035-12-31) and `bioguardia_time_spine_hour` (the same range, hourly, for the patrol hour grain) live in `bioguardia_shared`, so the read-only user can read them. They have no Silver parent: tag `gold_static`, built on a full rebuild, while `gold_shared` is empty, or by name. The range starts at the simulator's `WORLD_START`; the live check fails when a mart date falls outside it.

## Reading the metrics from governed-metrics-mcp

`semantic_manifest.json` names its relations in catalog `iceberg`, the catalog dbt writes. The read-only user `governed-metrics-mcp` reads the same tables through `iceberg_readonly` only ([Trino access](trino-access.md)), so a consumer that compiles a metric to SQL maps `iceberg.` to `iceberg_readonly.` before running it. The live check runs MetricFlow's SQL that way.

## MetricFlow CLI

`dbt-metricflow==0.15.0` (Apache-2.0) is in the runtime image's dbt venv. It pins `metricflow==0.213.0`, the version dbt-core 1.12.6 already brings in, and adds the `mf` CLI with five small packages. `mf` reads the semantic manifest only from `<project>/target/`, and the repository's `dbt/` is mounted read-only, so it runs through `dbt_exec --mf`: that links the project into the work volume, runs `dbt parse` there, and starts `mf` with the Trino password in its environment (never argv), as for dbt. A unit test fails if a script or integration test calls `mf` or `dbt` directly.

`mf` checks PyPI for a newer `dbt-metricflow` on each start (one GET to `pypi.org`, 1 s timeout, failures ignored). It sends the package name only. MetricFlow's own telemetry is a local Python log handler; dbt usage stats are off in the image.

## Checks

- Unit, no stack: `tests/unit/lakehouse/test_bioguardia_semantic_layer.py` (the metric list, boundary and column checks with planted positive controls, time grains, descriptions and grains) and `test_dbt_exec.py`.
- Parse: `make dbt-parse` writes `semantic_manifest.json` with every semantic model and metric.
- Live: build the spines once (`docker compose --profile lakehouse run --rm -T spark python -m open_data_platform.lakehouse.dbt_exec build --select bioguardia_time_spine_day bioguardia_time_spine_hour --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path /opt/odp/work/dbt-target --log-path /opt/odp/work/dbt-logs`), then `uv run pytest -m integration -s tests/integration/lakehouse/test_bioguardia_metrics_live.py`. It runs `mf validate-configs`, compares one metric per mart (plus richness, a ratio by zone, slices by reserve and taxon group, and the carbon stocks at the latest measured month, also over a period that ends in an unmeasured one) against hand-written aggregates as the read-only user, runs the carbon stock SQL over planted zone-months, runs one `mf query` end to end, and checks that every mart time column sits on its grain inside the spines. Only counts, totals, one period's dates and the planted values leave Trino.

### Naive occupancy live verification (ODP-193)

Use a local stack with the ODP-175 Gold data or an equivalent mart of about
381,000 rows. First run the occupancy case by itself, then run the whole metric
module against the same data.

```sh
uv run pytest -m integration -s --durations=1 \
    'tests/integration/lakehouse/test_bioguardia_metrics_live.py::test_metric_matches_a_direct_aggregate_of_the_mart[bioguardia_naive_occupancy]'
uv run pytest -m integration -s tests/integration/lakehouse/test_bioguardia_metrics_live.py
```

Record the mart row count, the occupancy query's Trino elapsed time and
mismatch count, and the full module's pass and skip counts. The comparison
must finish within its 300-second query limit with zero mismatches. The
planted-group cases verify mismatch detection separately from the mart-scale
run.

## Adding a metric

Add it to the mart's `semantic.yml` with a description and `config.meta.grain`, add its name to `EXPECTED_METRICS`, and add a live check when it aggregates differently from the metrics already checked. A new `mart_bioguardia_*` outside `bioguardia_reconciliation` fails the unit test until it has a semantic model, and a model with a semantic model fails it until `mart_bioguardia_export_days.sql` has its `-- depends_on` line ([record of loaded days](gold-layer.md#record-of-loaded-days-odp-201)).
