# Gold layer

Business marts built with **dbt-trino** from [Silver](silver-layer.md). Grain, keys, and mart definitions stay in [Gold model design](gold-model-design.md). Decision context: [ADR-0005](../decisions/0005-compute-and-transform.md), [ADR-0012](../decisions/0012-medallion-layers.md).

## Pins (P2-06)

| Component | Version |
| --- | --- |
| dbt Core | `1.12.6` (via `dbt-trino`) |
| dbt-trino | `1.11.0` (group `dbt` in `pyproject.toml`; installed only in the runtime image venv `/opt/dbt-venv` since P3-03) |
| Trino | `trinodb/trino:484` (Compose `lakehouse` profile) |
| Catalog | Iceberg JDBC `local` on PostgreSQL (`ICEBERG_CATALOG_DB`) |
| Warehouse | `s3a://{ODP_WAREHOUSE_BUCKET}/gold/{schema}/{table}` |

Silver remains the **Spark** writer. Gold only reads `iceberg.silver.*`.

## Layout

| Iceberg schema | Contents |
| --- | --- |
| `gold_shared` | `dim_date` |
| `brazil_geography` | Municipality and ZIP-prefix dimensions + quality findings |
| `marketplace_operations` | Olist ops facts, dims, marts |
| `customer_crm` | Customers, reviews, CRM marts |
| `seller_acquisition` | Marketing funnel facts and marts |
| `catalog_commerce` | DummyJSON catalog |
| `storefront_behavior` | Demo clickstream |
| `olist_synth_operations` | olist-synth-cdc star |
| `gold_staging` | `quarantine_findings` (MinIO JSONL staged for contract violations) |
| `bioguardia_shared` | BioGuardia zone and species dimensions, export days (gaps), quality findings (ODP-103) |
| `bioguardia_biodiversity` | Species activity, zone diversity, camera effort and occupancy, quality findings (ODP-103) |
| `bioguardia_operations` | Patrol coverage, quality findings (ODP-103); deforestation alert response time (ODP-138); incident lifecycle, enforcement outcomes (ODP-157) |
| `bioguardia_restoration` | Planting survival, carbon stock, quality findings (ODP-157) |
| `bioguardia_watershed` | River level and flood alerts, soil-moisture drought, findings ([ODP-204](#watershed-marts-odp-204)) |
| `bioguardia_reconciliation` | Export control totals, duplicate keys, Bronze-to-Silver row lineage (ODP-101 R1), fines against payments (R3) and the reconciliation findings; generated against landed telemetry events (ODP-142 R2) and their findings |
| `bioguardia_wildfire` | Fire detection lead times, zone fire risk, quality findings ([below](#wildfire-odp-102), ODP-102) |
| `gold_audit` | `gold_pending_changes` and `gold_applied_changes`, the bookkeeping of incremental Gold (ODP-103) |

Every model is a **full refresh** (`table` + `on_table_exists: replace`), except the BioGuardia marts that read an append table, which are incremental by period ([below](#incremental-gold-by-changed-period-odp-103)), three BioGuardia reconciliation tables, which are incremental by export execution ([below](#bioguardia-reconciliation-odp-101)), the three stream completeness tables, which are incremental by day ([below](#stream-completeness-odp-142)), and the marts over telemetry Silver, which are incremental by local day ([below](#telemetry-marts-by-local-day-odp-204)). Fire detection and the wildfire findings are computed whole and written by one `MERGE` ([below](#wildfire-odp-102)). Dimensions are type 1. SCD Type 2 is P4-08 only.

## Incremental Gold by changed period (ODP-103)

A model that reads a BioGuardia append table (19M acoustic detections, 2.3M track points and 0.6M camera images a day at scale 1) is incremental; one that reads only snapshot or change tables is a full table. The ODP-157 models are full tables: they read change tables (incidents, notices, planting lots, soil results, a few hundred to 2,500 rows a day at scale 1) and the canopy surveys, an append table of 3,000 rows a month, so a build re-reads small tables, and late lab results, survival checks and incident tombstones need no period bookkeeping. Their measured build times are in the [epic report](../epics/bioguardia-gold.md#reports). The pattern is in `dbt/macros/gold_incremental.sql`, and later Gold issues reuse it:

| Piece | What it does |
| --- | --- |
| `meta.gold_drivers` (schema.yml) | The Silver datasets whose changed days a model rebuilds, as `<source_id>.<dataset>` |
| `gold_audit.gold_pending_changes` | The rows of `silver_audit.changed_days` (ODP-149) each model has not applied. Built first in every build that selects an incremental model, and fixed during it, so the model, the strategy and the post-hook read one set. It declares every Silver table an incremental model reads (drivers, and lookups such as `devices` and `patrols`) as a `depends_on` source, so ODP-147's `source:silver.<t>+` selection builds it whenever it selects an incremental model (`tests/unit/lakehouse/test_gold_incremental.py`). A lookup change alone leaves nothing pending, so the incremental models change nothing |
| `gold_day_predicate('<day column>')` | The Silver filter: the literal days of the changed periods (`gold_grain` `day` or `week`, Monday start), so Trino reads only those `_event_day` partitions. Every row with a day on a first build, a full refresh, or a pending row with `scope = 'table'` (a Silver rebuild). A row whose `_event_day` is NULL (its event time did not parse, ODP-158) belongs to no period: no mart counts it, and the domain's findings model reports it as a contract violation |
| `gold_period_predicate('<period column>')` | The same set as periods, for a model that reads a Gold parent |
| Strategy `replace_periods` | One `MERGE` per model: inserts new keys, updates rows whose values changed, deletes the target rows of the changed periods that the new result lacks. One Iceberg commit, so a reader sees the old or the new period. With nothing pending it runs no statement on the table. dbt-trino's `delete+insert` and `microbatch` are two statements |
| `gold_record_applied()` post-hook | Logs the applied rows in `gold_audit.gold_applied_changes`, keyed by the whole `changed_days` row, so a Silver retry under the same run label with another day stays pending |

Re-running: with nothing pending a model changes nothing; a failure before the `MERGE` commits leaves the rows pending; a failure after it and before the log re-applies the same periods next time, from the same Silver, with the same rows. Dropping a table rebuilds it whole. A column change needs a full refresh (`on_schema_change: fail`). Gold incremental tables are partitioned by their period column. A model whose period is keyed on another table's day (an alert whose linked incident changed) would need its own affected-periods query, which the pattern has no hook for: `changed_days` names the incident's or notice's day, not the alert's. `mart_bioguardia_alert_response` (ODP-138) is therefore a full table; its inputs are change tables of about 150 alerts a day at scale 1. Revisit when its rebuild gets slow.

Limits: `changed_days` and the applied log grow by a few rows per drop and model (metadata). A patrol that lands after its fixes leaves its earlier periods under zone `unknown` (and their `patrol_unknown` findings) until those periods change again or Gold is rebuilt.

As-of zone (ODP-175, Filipe, 2026-12-20): the device marts (species activity, camera effort, camera occupancy, and zone diversity through species activity) count each device-day under the zone of the devices Type 2 version ([SCD Type 2](silver-layer.md#scd-type-2-odp-96)) valid at the end of that local `-03:00` day, the zone of that day's devices drop. The macro `bioguardia_device_as_of` renders `valid_from < next local midnight AND (valid_to IS NULL OR valid_to >= next local midnight)`, ODP-173's half-open rule at the instant before midnight. So a camera-day is in one zone, and camera-days summed over zones equal Silver; on the day a device moves, its hours before the move count in the new zone. A device-day with no version (never registered, before its first version, from the day its delete takes effect) counts under `unknown` with a `device_unknown` finding, and a full rebuild keeps it there: nothing is filled from the device's later zone.
- The Type 2 table is a lookup, not a driver: a refresh that changes only it leaves nothing pending. A Type 2 run changes versions only inside its window, from the end of the previous applied devices date to the end of its own (zone is an undated group: a change lands at `updated_at` inside the window, else at the window start; a delete closes at the window start; a version 2 of a date older than the latest applied is not applied). The refresh applies a day's devices drop in the same run as that day's detections, so a device-day is built once its zone is final, and the live rebuild equalled the incremental marts. Two cases leave built device-days on their old zone until `make live-rebuild`: a devices drop for a date whose detections Gold already built (its changes land inside its window, which can reach back over earlier days since the previous applied devices date), and a version 2 of the latest applied devices date (it restates its date's window; not exercised live). A devices drop older than the latest applied date is `behind` and changes nothing. A Type 2 `--full-rebuild` can restate older windows too; `make live-rebuild` rebuilds Gold after it.
- Guard: each device mart cross joins `bioguardia_devices_scd2_ready()` and filters on it, so in every build path its own `MERGE` query fails before it commits when the devices Type 2 watermark is older than the latest devices execution in the Silver manifest (by date, then version). The watermark is the writer's own: the latest execution that `silver_audit.scd2_applied` records as applied or that the table holds in `_written_execution`, so a run whose table commit landed before a lost audit row does not hold Gold. One case differs from the writer: a Type 2 table dropped by hand while `scd2_applied` still lists the latest execution passes the guard, and device-days built before `silver-scd2` refills it count under `unknown`; rebuild the Type 2 table, then Gold (`make live-rebuild`). A stack where `silver-scd2` never ran has no `scd2_applied` table, and the device marts fail on it. The changed days stay pending. The refresh's own order (`silver-scd2` before `dbt-build`) and its Type 2 checks hold Gold first; the guard covers a build started another way, such as `make live-gold` after a failed `silver-scd2`. `dbt/tests/controls/devices_scd2_guard_catches_a_lag.sql` is its positive control. Every `unique_key` column is NOT NULL, because the `MERGE` matches keys with `=`. `MERGE` writes delete files in Gold; compaction is ODP-60.

## Telemetry marts by local day (ODP-204)

Telemetry Silver rewrites hours when events arrive late, and it has no `changed_days` rows. A mart that reads it takes its changed days from the input files instead (`dbt/macros/gold_local_days.sql`):

| Piece | What it does |
| --- | --- |
| `gold_local_day_state` | One fingerprint per local (`-03:00`) day, from the Iceberg `$files` metadata of the inputs: the last commit that wrote each partition, its files and its rows. It can also cover whether the day's ops drop landed, and the as-of zones (ODP-175) of one device type |
| `day_build_id` | The fingerprint each row of the mart was built from |
| `gold_local_day_changes` | The days whose fingerprint differs from the mart's, fixed when the model compiles. The model reads only those days, as plain ranges on the UTC hour, so Trino prunes the rest |
| Strategy `replace_local_days` | One `MERGE` replaces those days: one Iceberg commit, and no statement on the table when no day changed. It reads the list of days back from a comment in the compiled model, so it never deletes a day the model did not read |

There is no watermark, so a late, missed or failed build needs no repair: the next one finds the same days. A changed rule or dbt var changes no file and needs `--full-refresh`. Compacting an input changes its fingerprints, so its days are built again with the same values. For that, a rounded mean or sum of doubles is taken of decimals: a sum of doubles depends on its order, and rounding does not hide it when the value is half way between two roundings.

**When a mart is held** (`dbt/macros/bioguardia_telemetry.sql`). A held mart keeps its last result, and the build stays green:

| Telemetry Silver | Mart |
| --- | --- |
| Unchecked: a run did not finish or pass its checks | Held |
| Some of the tables the marts read are missing | Held |
| All of them are missing | Held when it has rows that only telemetry can give (`meta.telemetry_evidence` in its `schema.yml`), else built as on a batch-only stack |
| All there and checked | Built |

`dbt-build` looks at the tables once and passes the answer to dbt, so every mart and the record below agree on it. A first build and a full refresh are never held: with telemetry unchecked or missing they give a mart without it, and the next good build adds it.

`scripts/lib/telemetry_marts_check.sh` holds the live rounds the telemetry marts share: a build with nothing new, a late Silver run, a `MERGE` killed in Trino, a full refresh, the held states and a failed mart. `dbt/tests/controls/local_days_follow_files_drops_and_zones.sql` is the positive control of the day rules.

### Watershed marts (ODP-204)

Two marts in `bioguardia_watershed`. Their days start at the first landed ops drop, and they build with whatever telemetry is there: backfilled days, live days, or none.

| Mart | Grain | Rules |
| --- | --- | --- |
| `mart_bioguardia_river_gauge_hours` | Gauge, local (`-03:00`) hour | Minimum, mean and maximum of the calibrated `water_level_cm`, and the `water_level_high` and `water_level_critical` alerts. An hour with an alert and no reading has a row with a NULL level. The zone is the gauge's as-of zone (ODP-175), so a devices change that moves a gauge rebuilds the days since the move |
| `mart_bioguardia_soil_drought` | Zone, local day | Mean of the zone's hourly means of the calibrated `vwc_pct`, the drought index and its level. The zone comes from telemetry Silver, which rewrites the hours of a moved sensor |

- **Drought index.** `SWDI = 10 x (moisture - field capacity) / (field capacity - wilting point)`, the Soil Water Deficit Index of Martínez-Fernández et al. (2015); the formula was checked in Remote Sensing 9(11):1168. Every zone is taken as clay, 36% and 22%, the middle of the ranges in FAO-56 Table 19 (dbt vars `bioguardia_soil_field_capacity_pct` and `bioguardia_soil_wilting_point_pct`; a change needs `--full-refresh`). The levels are `none` (0 or more), `mild` (-2 to below 0) and `moderate_or_worse` (below -2). Severe and extreme are not told apart, because no source for their limits was confirmed (Filipe, 2026-12-23).
- **Provisional days.** Rows after the last landed ops export date are there with `provisional = true`: the current hours of a live stack, or the last local hours of a backfill. Every watershed metric leaves them out, so the metrics and the record of loaded days end on the same day. The flag turns false when a drop of that day or a later one lands and Gold is built. A rejected drop with later ones landed is not provisional.
- **Hourly refresh (ODP-205).** `dbt-build` builds both marts with each ops drop. Between drops, `watershed_gold_hourly` builds them after each checked telemetry Silver run ([hourly watershed refresh](airflow-local.md#hourly-watershed-refresh-odp-205)). Late uploads rewrite an hour for about 25 h, so a recent day is replaced several times; a run replaces the days whose files changed and no other. The findings and the record of loaded days wait for the drop.
- **No reading is not a normal level.** A gauge without readings or alerts has no row. A zone-day without a moisture value has no index and no level. A sensor without a devices version counts under zone `unknown`, which has no index, and gives a `device_unknown` finding. `fct_bioguardia_watershed_findings` also reports `zone_unknown`, a zone that the zones table lacks. The contract violations of `devices` are in the biodiversity findings.
- **Alerts and levels.** In the generated data a gauge's level is noise around a fixed value and flood alerts are drawn at random, so high alerts do not line up with high levels. A flood that turns critical raises one alert of each type.
- **Reconciliation.** Each mart's test recomputes its days from telemetry Silver and compares keys, counts and values. It compares the days whose fingerprint is current, and it fails on a landed day that has inputs and is missing from the mart. While telemetry Silver cannot be read it compares nothing.

Limits:

- A named day says the marts were built with that day's drop. It does not say the day's telemetry is complete: stream completeness (R2) does.
- When a mart is new and its first build runs while telemetry is unchecked or partly missing, the days the record already named stay named without it, until the next good build. It happens once per mart.
- After a gateway stop of more than 2 hours, an accepted reading or alert can sit up to 2 hours late ([ODP-191](https://github.com/FilipeOliveira94/open-data-platform/issues/191)): in the wrong hour or, near midnight, on the next local day. Backfilled history has no such stop.
- On a stack whose telemetry Silver last ran before ODP-203, the `alerts` table is missing. The marts are held and the record names no new day until telemetry Silver runs once and passes its checks (`make telemetry-silver ARGS=run`, then `ARGS=check`). The build log says so.
- After a `dbt-build` that held the marts (telemetry unchecked), the hourly refresh can bring them up to date before the record of loaded days names the new day. The record catches up with the next ops drop.
- The hourly refresh looks at the telemetry checks once, before dbt starts. The DAGs share a pool, but a `make telemetry-silver` by hand during a refresh can put half-written hours in the marts until the next one.
- Each hourly refresh adds two Iceberg commits, 2 to 4 MB a day for both marts in the first days at scale 0.1 (estimate, [measurements](airflow-local.md#hourly-watershed-refresh-odp-205)). The daily growth increases with the number of snapshots, and nothing expires them yet (ODP-60).
- A day with input files and no row for a mart (hours of other sensors only) has nowhere to keep its fingerprint. Each build reads that day again, and commits nothing.
- The marts are partitioned by local day, and Trino lets one writer open 100 partitions by default. A first build or full refresh over more days than that may fail; it was not tried.

The live check is `scripts/odp_204_watershed_check.sh`.

## Record of loaded days (ODP-201)

`bioguardia_shared.mart_bioguardia_export_days` tells a reader which export days are loaded. It never names a day before every model behind a BioGuardia metric has it. Gold tables are written one at a time, so two tables hold the days:

| Table | Written | Read by |
| --- | --- | --- |
| `gold_audit.gold_bioguardia_export_days` | Early in the build, from the Silver manifests | The models that need the days while the build runs. The read-only Trino user cannot see `gold_audit` |
| `bioguardia_shared.mart_bioguardia_export_days` | Last, as a copy of the calendar | Readers: the metric `bioguardia_export_days_landed` and SQL. No model reads it |

- **Order.** The record has one `-- depends_on` line per model with a semantic model (the marts, and the zone and species dimensions). dbt writes it after all of them and skips it when one of them, or one of its error-level tests, fails. Readers then keep the days of the last good build. A model no metric reads (findings, reconciliation) does not hold it back.
- **Selection.** `dbt-build` selects everything downstream of the pending Silver tables, so a build that reaches any of those models also reaches the record. A failed build clears no Gold mark: the next one selects the failed model again before it writes the record.
- **Held telemetry marts (ODP-204).** A build that holds a telemetry mart ends green without the new days in it. The calendar marks such a build (`telemetry_held`), and the record then keeps its own rows: no new day and none dropped. The mark stays until a later build writes the calendar and those marts again. A record that is empty or fully refreshed during such a build names no day until the next good one. Its reconciliation test accepts missing days only while the mark is set.
- **Writes.** The record is one `MERGE` (`replace_loaded_days`): a build that changes no day commits nothing to it.
- **Gaps.** A rejected drop stays a `drop_landed = false` row in both tables.
- **A new model behind a metric** adds its `-- depends_on` line to the record and, if it needs the days, reads the calendar. `tests/unit/lakehouse/test_bioguardia_semantic_layer.py` fails without the line; reading the record would be a cycle, which dbt refuses.
- **By hand.** Build with `dbt-build`. A `dbt build --select` that includes the record but not a mart that failed before it would name a day that mart lacks. So would `make live-gold` after a Silver run that failed halfway, once `silver-checks` was run by hand and passed: until then Gold is blocked, but it does not check for datasets still pending in Silver. The scheduled DAG stops at the failed Silver task, and `make live-refresh` at the failed step.
- **Reconciliation.** After a failed build the record trails the Silver manifests on purpose, so its reconciliation test fails until the next good build.

A stack whose Gold was built before ODP-201 creates the calendar once, and one built before ODP-204 builds it again, for its `telemetry_held` column. Until then, or until the next BioGuardia drop, the weekly reconciliation tests that read the calendar fail, and so does any build that reaches a model behind a metric, because the record itself reads it. The record keeps its days:

```bash
docker compose --profile lakehouse run --rm -T spark python -m open_data_platform.lakehouse.dbt_exec run --select gold_bioguardia_export_days --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt --target-path /opt/odp/work/dbt-target --log-path /opt/odp/work/dbt-logs
```

The live check is `scripts/odp_201_loaded_days_check.sh`.

## BioGuardia Gold boundary (ODP-103)

Gold holds aggregates and events, never a person's data ([`docs/BIOGUARDIA.md`](../BIOGUARDIA.md)). The forbidden column names and patterns are one dbt var, `bioguardia_gold_boundary` in `dbt/dbt_project.yml`, which names every `classification: pii` field of the BioGuardia contracts plus person ids, track keys, free text and image fields.

- CI: `tests/unit/lakehouse/test_bioguardia_gold_boundary.py` finds every model under `dbt/models/bioguardia_*/` and fails when one declares a forbidden column, lacks `column_types` with `exact: true` or the `gold_boundary` test, or when the var misses a contract `pii` field. Positive controls plant each kind of column. `open_data_platform.lakehouse.gold_boundary` holds the logic for later checks (ODP-140's semantic models).
- Live: `gold_boundary` fails on a forbidden column of the built table (`information_schema`), and `column_types` with `exact: true` fails on a column the YAML does not declare. dbt model contracts were not used: dbt-trino 1.11 enforces them as `CREATE TABLE` then `INSERT`, two commits with an empty table between.
- Values: a key column (`business_key`) can hold a source key as JSON. `gold_boundary_keys` fails on a value whose JSON key the var forbids (`{"patrol_id": …}`), and the CI test requires it on every `business_key`. The operations findings key a contract violation by its quarantine sidecar and row index, because the staged key of a patrol or track point is the patrol id.
- Rows: `human_voice` segments and camera images with people (`is_human`) never enter a mart; the unit tests plant both.
- A new BioGuardia Gold model goes in a `bioguardia_*` folder with the two tests; the CI test needs no change.

Quarantined rows follow the other sources: `quarantine_flag` keeps them in Silver with `_quarantined = true`, the marts count them, and each BioGuardia Gold schema has a `fct_*_quality_findings` model with the contract violations (`silver_action` `flagged`) and its business anomalies. Contract violations come only from the quarantine sidecars of executions in force, which the Silver export manifest names (`bioguardia_quarantine_in_force`): each date at its greatest version (a version 2 supersedes all of version 1 in Silver while the version-1 sidecars stay staged, and a table that version 2 delivers clean has no version-2 sidecar), and for a snapshot table only the latest date that delivered it, as Silver holds that snapshot alone. A finding id includes its sidecar key, so a violation that persists in a snapshot gets a new id each time the snapshot moves to a new date; nothing keys on the id across builds. A change table (`patrols`) keeps the findings of every date in force, so a flagged row that a later date corrects is still reported from its earlier date, as for the other sources. The business anomalies are: `device_unknown`, `patrol_unknown`, `export_date_missing`, `zone_without_reserve` and `event_time_unparsed`; ODP-138 adds `incident_unknown` for an alert whose linked incident is not in Silver and `duration_negative`; ODP-157 adds `incident_unknown` for a notice whose incident is not in Silver (keyed by the notice id; `source_dataset` tells the two apart), `zone_unknown` (a carbon zone-month without a zone area), `soil_analyte_missing` and `survival_pct_out_of_range`; ODP-102 adds `fire_signal_without_zone`. Two flagged values stay in the measures (Filipe, 2026-12-12): a negative fine stays in the enforcement sum, and a lot with `seedlings_count <= 0` stays in the planted counts but leaves the survival weights, where a negative weight would push survival past 100%. A row whose event time is missing or does not parse is reported once, as the contract violation (`null_violation` or `type_mismatch`) of that field (ODP-158). `event_time_unparsed` stays as a guard: it reports a row without an event day that no staged finding explains, so it is zero unless the drop was landed before ODP-158 or the landing rule and Silver disagree. `survival_pct_out_of_range` works the same way: a survival value that landing reported as `out_of_range` is the contract violation only (ODP-188). A row with a date outside its field's [range](data-contracts.md#date-ranges-odp-196) is an `out_of_range` contract violation and still counts in the period of that date (ODP-196). A row whose species or zone does not exist is a `missing_reference` contract violation and stays in the marts under that id (ODP-189); no business anomaly repeats it, except that a canopy survey or soil sample of a missing zone also gives a `zone_unknown` for its zone-month. An `event_time_unparsed` finding is keyed by the Bronze object and row index, never by the source key, because a track point's key is `patrol_id` and `seq`.

Reconciliation: every Gold model has a test under `dbt/tests/reconciliation/<schema>/` (tag `reconciliation`). The device-based marts reconcile zone-free totals against Silver (detections, individuals, images, camera-days), patrol coverage reconciles fixes and patrol-hours, export days reconcile against both manifests, planting survival reconciles lots, seedlings and exact surviving seedlings per check, carbon stock reconciles surveys and latest soil samples, incidents reconcile one row per Silver incident, enforcement reconciles notices and the exact BRL total, fire detection reconciles its alerts, hotspots and reports with Silver, zone fire risk reconciles its days and hotspots, and `gold_pending_changes` checks that no changed day of a driver is left unapplied after a build.

One ephemeral helper (`int_order_primary_payment`) supports marketplace marts and is not a Gold table.

## BioGuardia reconciliation (ODP-101)

R1 checks every BioGuardia export drop (both sources, 23 tables) from its manifest through Bronze to Silver, in `bioguardia_reconciliation`. The tables, their Silver rule (`snapshot`, `change` or `append`), keys and control-total columns with their scale are one dbt var, `bioguardia_export_tables` in `dbt/dbt_project.yml`; `tests/unit/lakehouse/test_bioguardia_reconciliation.py` compares it with the generator's catalogs, the contracts and the Silver policies.

| Model | Grain | What it holds |
| --- | --- | --- |
| `mart_bioguardia_export_control` | source, execution, table, measure | Each manifest control total (`rows` and every `sum_<column>`) next to the same total over the Bronze text, parsed as the generator parses the plain decimals it writes (extra fraction digits truncated, empty or other text skipped; shapes it never writes, such as `+5`, are skipped too and show as a mismatch), as `decimal(38,4)`; `matches` is exact equality |
| `fct_bioguardia_export_duplicate_keys` | source, execution, table, key | Each key delivered more than once inside one execution, with its record count. A table whose key is a person or track id (staff, citizen reporters, patrols, track points, deleted records) is keyed by the Bronze object and row index of its first record instead |
| `mart_bioguardia_export_lineage` | source, execution, table | Bronze rows, Silver rows, and the Silver rule that explains every other row: `superseded_by_version`, `duplicate_key`, `null_key`, `superseded_by_newer_row`, `deleted` (a tombstone), `not_latest_snapshot`; `unexplained_rows` is what is left, and the reconciliation test requires 0 |
| `mart_bioguardia_fine_reconciliation` | class | R3, below: notices, payments and refunds per class, with the exact BRL due, paid and refunded, and the last ops and finance export dates in Silver |
| `fct_bioguardia_reconciliation_findings` | finding | `check_name` `r1_export_totals`: a control mismatch, a duplicate key or an unexplained difference, keyed as above. `r3_fines`: a notice in a flagged R3 class (keyed by `notice_id`) or an unmatched payment (keyed by `payment_id`), with its payment-row count; no export date or amount |

- Incremental by execution, with the custom strategy `upsert_changed`: one `MERGE` that inserts new keys and updates rows whose values changed, never deletes. The pending executions are read at compile time (`bioguardia_pending_executions`) and inlined as literal lists, so Trino reads only their Bronze partitions. The control table computes each Bronze execution it has no row for. The duplicate keys and the lineage take their candidates from the control table, built first in the same build, so a drop that reaches Bronze during a build waits for the next build in both; the duplicate keys use the lineage table as their tracker, as an execution without duplicates leaves no row. So build the two together (the default build and ODP-147's selection do): the lineage built alone would mark new executions done before the duplicate keys saw them. Duplicate keys are found in two steps, a 64-bit hash of execution, table and key for the candidates and then the exact key text, because a full refresh over 31M Bronze rows ran out of Trino memory grouping by the key text.
- The lineage of change and snapshot tables is recomputed for every execution on each build, because a later drop can supersede, delete or replace an earlier row; append tables count only the pending executions (every execution of a date with a new manifest entry, so a version 2 recomputes its version 1). An append row is written once: if Silver were rebuilt or lagged Bronze when the row was computed, it would keep a non-zero `unexplained_rows` until `dbt build --full-refresh --select path:models/bioguardia_reconciliation`. In the medallion run the Gold build starts after the whole Silver step, so Silver does not lag there. A version 2 moves all of version 1 to `superseded_by_version`; corrections are counted there, not listed per key (Filipe, 2026-12-13).
- Two ephemeral views under `dbt/models/reconciliation_internal/` hold the raw Bronze and Silver records (keys, lineage columns, raw measure text). They sit outside the `bioguardia_*` folders, so the boundary test does not apply to them: no Gold table holds their columns. The Bronze view declares the Silver export manifests as `depends_on`, so ODP-147's selection builds R1 whenever a drop reaches Silver.
- Personal data: the duplicate-key and findings `business_key` hold a JSON key or a Bronze row address, checked by `gold_boundary_keys`. Measures are counts and sums.
- Evidence: `scripts/odp_101_reconciliation_check.sh` lands the generated drops round by round and compares the findings with the generator's planted lists (`scripts/odp_101_planted_compare.py`, which reads `odp-evaluation`; the pipeline never does). Results are in the [epic report](../epics/bioguardia-gold.md#reports).

R3 compares every Silver infraction notice with the finance payments that name it, on the current Silver state, in exact BRL. It is a full table each build, because a payment posted today can reclassify a notice issued weeks ago (Filipe, 2026-12-13); it reads all notices and payments, about 550 rows a day at scale 1. The rules are one macro, `bioguardia_fine_classes` in `dbt/macros/bioguardia_fines.sql`, which both the mart and the findings use, so per-notice amounts exist only inside the query. Per notice, due is the fine (0 when cancelled), paid the non-refund payments, refunded the refunds, and net their difference; Silver keeps one row per `payment_id`, so a re-delivered payment counts once. The first rule that holds sets the class:

| Class | Rule | Finding |
| --- | --- | --- |
| `invalid_amount` | Fine NULL or negative | Yes |
| `no_payment` (cancelled) | Cancelled, no payment or refund rows | No |
| `paid_after_cancellation` | Cancelled, net above 0 | Yes |
| `refunded` | Cancelled, net 0 | No |
| `refund_without_payment` | Cancelled, net below 0: refunds above the payments on record (Filipe, 2026-12-15) | Yes |
| `no_payment` (open) | No rows and status not `paid` | No |
| `matched` | Net equals the fine | No |
| `overpaid` | Net above the fine, duplicate payments included | Yes |
| `in_transit` | Status `paid`, net below the fine, and no finance drop landed for the status day (local date of `status_changed_at`) | Yes |
| `partial` | Net below the fine otherwise: open installment plans, and a `paid` status with short payments once its finance day landed | Yes |
| `unmatched_payment` | A payment whose `notice_id` matches no Silver notice | Yes |

- Amounts compare with `=` on decimals, with no tolerance. The reconciliation test checks that the classes add up to Silver exactly: every notice once, every payment row once, and the fines, payments and refunds to the cent.
- The classes describe the state on the `ops_as_of` and `finance_as_of` dates. A notice whose history began before the first landed drop shows what Silver holds: a payment posted before it is missing, so a cancelled notice with only its refund is `refund_without_payment`, and a payment of a notice never delivered is `unmatched_payment`.
- Personal data: no offender or payer column is read; findings carry notice and payment ids, which name no person. The mart publishes class totals only, but a class that holds one notice shows that notice's own fine and payments; fines are not personal data, and offenders stay out of Gold (Stage 1 rule).

### Stream completeness (ODP-142)

R2 compares the telemetry events each device generated (its own daily counters, in the ops drop) with the ones that landed, per device and UTC day. Rules: `dbt/macros/bioguardia_stream.sql` and the three models, each fed by the one before.

| Model | Grain | What it holds |
| --- | --- | --- |
| `mart_bioguardia_stream_landed` | clock date, UTC day, stream, device | Distinct events that landed, extra copies, events quarantined for a wrong clock, and where the group starts in Kafka. Readings and health are Silver plus its quarantine (a quarantined event landed); alerts are the distinct ids in Bronze, the same events as Silver plus its quarantine (ODP-203) |
| `mart_bioguardia_stream_completeness` | UTC day, device | Generated, landed and missing per stream; the missing events of the device split into `device_dropped`, `gateway_skipped` and `unexplained`; `explained_above_missing`; `day_status` |
| `fct_bioguardia_stream_findings` | finding | One finding per device and reason on a compared day, one per stream for duplicates and ids that name no device, one per day that is not compared. Keys and counts only |

- **Days.** The day of an event comes from its `event_id` (`<device>-<yyyymmdd>-<R|H|A><position>`), so a wrong clock does not move it to another day's count.
- **Causes.** Missing events go to the device's own dropped count first, then to the gateway's skipped count, and the rest is `unexplained`. Both sources count per device and day, not per stream, so the classes do too (Filipe, 2026-12-22). When the causes add up to more than the loss, the excess is an `explained_above_missing` finding, because a count that is too high could hide a real loss of up to that size. A producer that stops again before it saves a checkpoint reports the same stop twice; R2 counts it once, by its `last_checkpoint`.
- **Reading bursts.** A `reading_burst` finding compares a device with the median of its type that day. The type comes from the devices Type 2 version valid on the day, behind the same guard as the device marts (ODP-175), so a later change of the devices table never changes the findings of a past day. A device with no version that day gets no `reading_burst`. The findings model fails, and the other two tables still build, while that Type 2 table lags Silver.
- **Which days are measured.** `day_status` is one value per day, and the loss columns are NULL unless it is `compared`:

| `day_status` | Rule |
| --- | --- |
| `not_streamed` | The day ended before the first landed event, or there is no telemetry. On a batch-only stack every day is this |
| `stream_partial` | The first landed event falls inside the day. A Kafka partition whose first landed offset is above 0 had expired events before it, so its first event counts as a start too |
| `no_counters` | The ops drop with the day's counters has not landed, or was rejected |
| `compared` | Every partition of readings and health holds an accepted event from 15:00Z of the next day or later: the 12 h device buffer (`bioguardia_stream_buffer_hours`), 2 h for a fast clock that Silver accepted (ODP-191), and 1 h of latency. A day compared once stays compared while its counters exist: events that vanish later show as loss, also when they were the first of the stream |
| `open` | None of the above: events of the day can still arrive |

- **What a build reads.** R2 compares state instead of reading `silver_audit.telemetry_changed_hours`: a Silver run killed after it wrote its audit rows, then retried under the same label, would leave its later commits unnoticed. The landed table stores a fingerprint of the Iceberg files behind each clock date (hour, last commit sequence, file and row counts from `$files`) and reads a date again when it differs, in either direction, so a rollback counts too. The other two tables store a fingerprint of each day's inputs (`day_build_id`). A build with nothing new writes nothing, and a missed or failed build is caught up by the next one.
- **Writing.** The strategy `replace_days` uses the same `MERGE` as `replace_periods` (`gold_replace_merge_sql`): one commit per table replaces the changed days and removes the rows that are gone, such as a device a counters version 2 no longer has. Between the commits of two tables, the later one is a build behind.
- **Trigger.** The landed table declares the counters as a `depends_on` source, so every ops drop builds R2 through `source:silver.bioguardia_ops__device_daily_counters+`. A day D is compared by the first ops drop after D+1 15:00Z. There is no separate DAG.
- **Unchecked or missing Silver.** `dbt-build` asks `lakehouse_state` whether every telemetry Silver run passed its checks, none is running or was killed halfway, and none left a rebuild unfinished. If not, it passes `bioguardia_stream_checked: false`: the three tables keep their last result, the batch marts build as always, and the next ops drop builds R2 again. A stack with no telemetry table reads as an empty stream. R2 also keeps its last result when some of the tables are missing (Bronze streams and Silver has not run yet; the build log names them) or when all of them disappear after their events were counted. To start over after a stream reset, run the three models with `--full-refresh`.
- **Alarm.** An `unexplained_loss` finding fails the weekly reconciliation test, not the Gold build, as in R1.
- **Evidence.** `scripts/odp_142_stream_check.sh` runs the live check; `scripts/odp_142_planted_compare.py` compares a day with the planted lists, the simulator and Bronze. Results are in the [epic report](../epics/bioguardia-gold.md#reports).

## Wildfire (ODP-102)

Two marts and a findings model in `bioguardia_wildfire` compare what the ground sensors, the satellite and the field reports saw of each fire. They follow the [telemetry mart rules](#telemetry-marts-by-local-day-odp-204): held while telemetry Silver is unchecked or partly missing, and part of the [record of loaded days](#record-of-loaded-days-odp-201).

| Model | Grain | Build |
| --- | --- | --- |
| `mart_bioguardia_fire_detection` | fire (`fire_id`) | Computed whole, written by one `MERGE` (`replace_table`): a late signal can move a fire's start or join two fires. An unchanged fire is not rewritten |
| `mart_bioguardia_zone_fire_risk` | zone, local (`-03:00`) day | Incremental by local day (`replace_local_days`), from the zone-hours, the hotspots and whether the day's ops drop landed |
| `fct_bioguardia_wildfire_quality_findings` | finding | Computed whole, written by one `MERGE` |

**Reported days.** Both marts cover the local days between the first and the last landed ops drop. Hotspots and incident reports arrive only with the daily drop, so a later day would show its fires as unseen by the satellite.

**A fire.** No source has a fire id, so a fire is derived: the signals of one zone with no gap above 10 hours (`bioguardia_fire_gap_hours`). A generated fire lasts at most 10 hours and an overpass comes at most about 9 hours after the last one.

| Signal | Source |
| --- | --- |
| Alert | `smoke_alarm` and `heat_spike` of `silver.bioguardia_telemetry__alerts`, in the zone the device had at the end of the local day (ODP-175) |
| Hotspot | `fire_hotspots` with a zone; one without a zone is outside every zone and is left out |
| Report | Incidents of type `wildfire`. `unauthorized_fire` is not a fire here (Filipe, 2026-12-23) |

- **Leads** are minutes between the first signals of each kind: NULL when one is missing, negative when the signal named first came later.
- **`sensor_status`** keeps "not detected" apart from "not observed": `alerted`; `silent` when a smoke sensor of the zone reported during the fire and raised nothing; `no_sensor_data` when none reported, which includes a stack without telemetry.
- **`observation_open`** marks a fire whose 10 hours of silence end after the last landed drop, so a later drop can still extend it. **`export_gap_days`** counts the days without a landed drop where another of its signals could lie.
- **`fire_id`** is the zone and the first signal in UTC. It can change while a late alert can still arrive (about 25 hours).

**Fire risk** counts signals of the day (Filipe, 2026-12-23). The limits are dbt vars; a changed one needs `--full-refresh`.

| Signal | True when |
| --- | --- |
| `smoke_signal` | The highest calibrated `smoke_ppm` is 100 ppm or more |
| `heat_signal` | The highest `temp_c` of a smoke sensor is 35 °C or more |
| `hotspot_signal` | A satellite hotspot fell in the zone |
| `wind_signal` | The mean wind of an hour is 8 m/s or more and another signal is true |

| Signals | `fire_risk_level` |
| --- | --- |
| 0 | low |
| 1 | moderate |
| 2 | high |
| 3 | very_high |
| 4 | extreme |

- The level is an observation of the day. The zone's monthly `fire_risk_class` is an assessment and is not used.
- A signal that was not observed is NULL and does not count, and `smoke_hours_observed` and `wind_hours_observed` say how much was. The level is NULL when neither smoke nor the satellite was observed, and for zone `unknown`. On a day whose drop did not land, the hotspot columns are NULL and `ops_drop_landed` is false.
- A zone-day has a row when a smoke or weather sensor reported or a hotspot fell in the zone.

**Findings.** Contract violations of `fire_hotspots`, `event_time_unparsed` for a hotspot without an event day that no violation explains, `device_unknown` for a fire alert of a device without a Type 2 version, and `fire_signal_without_zone` for a wildfire incident without a zone. Violations of incidents and devices are in the operations and biodiversity findings.

**Live check.** `scripts/odp_102_wildfire_check.sh` runs the rounds. `scripts/odp_102_fires_compare.py` compares the marts with the fires the generator made, which the pipeline never reads. The run of 2026-12-24 is in the [epic's reports](../epics/bioguardia-gold.md#reports).

## Quarantine staging

Contract-violation rows live under `quarantine/{source_id}/{dataset}/…/*.jsonl` in `ODP_RAW_BUCKET`. Before `dbt build`:

```bash
make stage-quarantine
```

Python reads those sidecars and writes one JSONL object at `gold/_staging/{run_label}/gold_staging/quarantine_findings/rows.jsonl` in `ODP_WAREHOUSE_BUCKET` (the run label since P3-13). Since P3-13 the step runs only while Gold is pending, that is after a Silver table changed; it still lists the whole `quarantine/` prefix (P3-07 kept this; reading the Bronze `_quarantine_reasons` column instead is a follow-up). Spark loads that file into `iceberg.gold_staging.quarantine_findings` (`gold_staging` namespace on the JDBC catalog). The Spark SQL names the object path and the columns. Finding values stay in the JSONL object. The CLI prints the row count. An empty sidecar set still creates the table with zero rows and deletes the staging object. The staged columns are the finding reason, field, primary-key JSON (`business_key`), object key, and `silver_action` (`excluded` or `flagged`, from the contract `on_invalid`, P3-07). The sidecar's full `record` is not copied. A sidecar of a dataset with no quarantine policy fails the step.

Quality facts union those rows with Silver-derived `business_anomaly` reasons from the model design. Each fact carries `silver_action`: `excluded` or `flagged` on a contract violation, NULL on a business anomaly. Reprocessing a quarantined record: [data contracts](data-contracts.md#reprocessing-a-quarantined-record-p3-07).

## Quality and reconciliation

Schema tests run with the Gold build. Reconciliation does not.

- `column_types` compares `information_schema.columns` with a type-family prefix (`varchar`, `bigint`, `integer`, `double`, `decimal`, `real`, `timestamp`, `date`, `boolean`).
- Money types (P3-18): an amount, a sum of amounts, `price + freight_value`, and a minimum or maximum stay `decimal` (a Trino `sum` of `decimal(12,2)` is `decimal(38,2)`). A ratio, a mean, or a median of money is a `double` computed from the exact sums (`cast(sum(x) as double) / nullif(cast(sum(y) as double), 0)`), because a Trino decimal mean keeps the scale of its input (the mean of 1.00 and 2.01 is 1.51) and a decimal quotient is rounded at six places (`decimal(38,6)` on Trino 484, checked 2026-11-22). The double keeps the full ratio and the `double` type its tests declare.
- Grain columns use `not_null` and `unique` or `unique_combination`. Closed sets from the contracts and the model design use `accepted_values`. Numeric bounds use `accepted_range`. Integer scores use `accepted_range` because `accepted_values` quotes every entry as varchar and Trino will not compare that list with an integer column.
- Orphan foreign keys stay in the tables (D-013). There is no relationship test that fails on them.
- Singular tests under `dbt/tests/reconciliation/<domain>/` fail by returning rows. One directory matches each Gold schema, including `gold_shared`. Population checks compare Gold keys with Silver (or with the parent fact). Measure checks compare counts and sums. Since P3-18 money sums are exact decimals and compare with equality (`scalars_differ`); the earlier `0.01` tolerance (`scalars_near`) hid binary rounding and is gone. The payment-mismatch finding keeps its business rule, "item GMV and collected amount differ by more than 0.01", now evaluated on exact amounts. The tag is `reconciliation`. `make dbt-build` and `make live-gold` exclude that tag. `make dbt-test-reconciliation` runs the full set. One domain is `dbt test --select tag:reconciliation,tag:<domain>`. The intended cadence is daily. The scheduler itself is Phase 3.
- dbt unit tests (dbt-core 1.12) build one model from a small fixture. Which models need one is the [unit-test rule](#unit-test-rule) below.

Bronze and Silver live checks are generated from the contracts and from `.local/bronze-source-counts.tsv`. See [Bronze](bronze-layer.md) and [Silver](silver-layer.md).

## Unit-test rule

Reconciliation compares totals, so a model can pass it with the wrong grain or the wrong denominator: the review fan-out (review R2) passed every check. A unit test fixes the rule on a fixture where the right and the wrong answer differ.

A Gold model needs at least one dbt unit test when it has any of:

- a join that can fan out (one-to-many) before an aggregate, or a pre-aggregation that prevents one;
- a tie-break (`row_number`, `min_by`, latest row wins, mode of a value);
- a rate, share, or mean whose denominator is a subset of the rows;
- a bucket, band, or threshold (`case` on a value);
- a rule for nulls or missing keys that keeps or forms a row (a null-municipality row, `unknown`, `mixed`).

The fixture covers the boundary: the tie, the item that would fan out, the row outside the denominator, the null key. A model that only casts, renames, looks up a many-to-one key, or groups by keys with plain counts and sums is exempt.

[`dbt/unit_test_policy.yml`](../../dbt/unit_test_policy.yml) lists every model under `dbt/models` once as `covered`, `exempt` (with the reason), or `pending` (with the issue). `tests/unit/lakehouse/test_dbt_unit_test_policy.py` fails when a model is missing from it or listed twice, when a `covered` model has no unit test, or when a model has a unit test but is not `covered`. A new model is therefore classified in the PR that adds it.

Tests live in `dbt/models/<domain>/unit_tests.yml`. `make dbt-unit` runs them (`dbt test --select test_type:unit`). `make dbt-build`, `make live-gold`, and the Airflow Gold build exclude `test_type:unit`, so a fixture test does not gate promotion of live Gold. They need Trino and the built parent models (dbt reads their column types), so CI does not run them yet. CI does check their inputs: `tests/unit/lakehouse/test_dbt_unit_test_inputs.py` compiles each test without Trino and fails when it lacks a `ref` or `source` that the model reads, `-- depends_on:` lines included (`rows: []` is enough for those). A call in a branch that the test's overrides turn off needs no input, as in dbt. An ephemeral input (`int_order_primary_payment`) is given as `format: sql` with every column cast.

A generic test that guards a published number gets a positive control in `dbt/tests/controls/`: a singular test that runs the generic test's own macro on planted values and fails unless it catches exactly the bad ones. The folder is tagged `test_control`, so `make dbt-unit` runs the controls with the unit tests and `dbt build` excludes them. The first one is `finite_catches_nan_and_infinity.sql`, the control of `finite` (ODP-166), which every BioGuardia Gold double column carries.

Status on 2026-11-22: 26 covered (one test each), 23 exempt, 7 pending (the `fct_*_quality_findings` models; their finding rules are proposed for P3-07).

## Commands

```bash
docker compose --profile lakehouse up -d --wait trino
make stage-quarantine
make dbt-parse
make dbt-build
# or
make live-gold

# Separate from the medallion run. Airflow runs it weekly (reconcile_gold).
make dbt-test-reconciliation
```

Since P3-03 dbt runs only in the shared runtime image (`docker/runtime`). The Make targets call `python -m open_data_platform.lakehouse.medallion_build dbt-parse|dbt-build|dbt-reconcile` in the `spark` service. Airflow calls the same module. The profile `dbt/profiles.yml` reaches Trino at `ODP_TRINO_HOST:ODP_TRINO_PORT` (`trino:8443`, HTTPS with the `odp` password since ODP-141) on the Compose network. dbt `target/` and logs go to the `odp_lakehouse_work` volume under the run label. The host does not install dbt. Before P3-03, dbt ran on the host through `uv run dbt` against `localhost:8080`; the 2026-11-06 result below used that path.

## Verification (2026-11-06)

Against Silver from `odp-raw` / `execution_id=run-001` (same snapshot as the model-design profile):

| Check | Result |
| --- | --- |
| `dbt build` | PASS=55 table models |
| `mart_late_orders` | 6_534 |
| On-time rate (`sum(on_time)/sum(eligible)` on `mart_delivery_performance`) | 0.932 (89_936 / 96_470 eligible) |
| `dim_date` | 3_774 days (2016-09-01 … 2026-12-31) |
| `dim_zip_prefix` | 19_015 |
| `dim_customers` | 96_096 |
| Quarantine staged | 1_603 rows (legacy `order_reviews` sidecar under contract v1 keying) |

## Limitations

- dbt reaches Trino inside the Compose network over HTTPS with the `odp` password (ODP-141, [Trino access](trino-access.md)). Trino stays on the `lakehouse` profile and publishes HTTPS `ODP_TRINO_HTTPS_HOST_PORT` (default 8443) for host clients; HTTP 8080 is no longer published.
- Quarantine staging replaces `gold_staging.quarantine_findings` through Spark with one `CREATE OR REPLACE TABLE … AS SELECT` (P3-11), so `make stage-quarantine` needs the JDBC catalog database and the runtime image Spark, same as Bronze. Trino reads the table afterwards. The staging JSONL is the finding payload at rest in the warehouse bucket. A malformed staging line can still surface in a Spark `FAILFAST` exception.
- Accidental schemas from early misconfigured runs should be dropped if present; `generate_schema_name` now uses the model schema as the Iceberg namespace with no `target.schema` prefix.
- dbt SSL warning from dbt-trino on HTTP local Trino is expected.
