# Silver layer

Typed, deduplicated Iceberg tables built from [Bronze](bronze-layer.md). Decision context: [ADR-0012](../decisions/0012-medallion-layers.md) (`approved`, P2-06). Bronze stays string-typed and keeps duplicate keys. This layer does not replace Bronze or raw objects.

**Write mode (P2-04, P3-13):** `WriteMode.FULL_OVERWRITE` per dataset — a Silver write rebuilds the whole table with one `CREATE OR REPLACE TABLE … AS SELECT` (one Iceberg commit since P3-11; see [atomic table replace](phase-2-lakehouse.md#atomic-table-replace-p3-11)). Since P3-13 ([ADR-0024](../decisions/0024-incremental-lakehouse-refresh.md)) a refresh rebuilds only the datasets pending for Silver: those whose Bronze table received new rows, plus any whose previous Silver write failed. The flag is `lakehouse_state.pending_layers` in the catalog database; it is cleared only after the Spark write succeeds, and that same transaction marks Gold pending. `--full-rebuild` (`make live-rebuild`) rebuilds every Silver table. A pending `append_only` dataset re-reads its whole Bronze table, so that rebuild grows with the dataset's Bronze history.

**Incremental merge (ODP-133):** a dataset whose `DedupPolicy` sets `write_mode=WriteMode.INCREMENTAL_MERGE` (the four `olist_synth_cdc` tables, `incremental_window`) is not rebuilt on the scheduled path. The refresh merges only the Bronze objects that Silver has not applied yet:

- **What it reads.** The registry table `lakehouse_state.silver_applied_objects` holds the objects (key, ETag, `dt`, `execution_id`) each merged table has applied, written in the transaction that clears the Silver flag. The merge script reads `bronze.<table> WHERE dt IN (…) AND raw_object_key IN (…)` for the new objects only, so the Bronze side of a run grows with new data, not with history. `dt` prunes files by partition; within one day every file is opened and filtered by key, because Iceberg truncates the `raw_object_key` bounds to 16 characters (measured 2026-12-10: rows scanned stayed batch-sized while files scanned grew with same-day executions). The copy-on-write `MERGE` still scans the unpartitioned Silver table for the join, which grows with Silver's distinct keys.
- **Survivor rule.** The batch is ranked with the same typed select, filters and `ORDER BY` as a replace. One guarded `MERGE INTO silver.<table>` by primary key (`lakehouse.merge`, ODP-46) then replaces a Silver row only when the batch survivor is greater on that same order (`updated_at`, `_ingestion_ts`, `execution_id`, `raw_object_key`, `record_index` as a number, NULLs lowest). `raw_object_key` and `record_index` identify one Bronze row, so the merged table equals a replace over the same Bronze rows, and merging a batch again changes nothing. A Spark integration test (`tests/integration/lakehouse/test_silver_incremental_merge.py`) proves both on copy-on-write and merge-on-read tables.
- **When it replaces instead.** The first refresh of a dataset (nothing applied), `--full-rebuild`, and any applied object that Bronze no longer holds or holds with a new ETag replace the table and reset the applied set. A pending dataset with no new object runs no Spark and does not mark Gold.
- **Checks.** A replace opens a `full` Silver check (the checks below). A merge opens a `batch` check that reads the Silver snapshot the last passed check stored (`layer_checks.baseline_snapshot_id`), the current snapshot, and the batch's Bronze partitions: Silver has one row per key, its keys are the baseline's plus the batch's, every batch key is in Silver once, and no quarantined batch row got in. A failed batch check keeps its objects for the next check. Without a stored or unexpired baseline the check is `full`. Which row survived is proven by the tests, not at run time.
- **Write properties.** `DedupPolicy.table_properties` sets Iceberg table properties (for example `write.merge.mode=merge-on-read`) when the table is created or replaced.
- **Quality counts.** A merge records the counts of the batch rows it read, not of the whole selection.

A table that does not exist, or whose schema differs from the contract, makes the `MERGE` fail; the dataset stays pending and `make live-rebuild` recreates it. A change to a merged dataset's casts, filters or survivor order does not fail: rows merged before and after it would mix, so such a change ships with `make live-rebuild`. The applied-object record carries no fingerprint of the SQL. CDC is Phase 4.

## BioGuardia drops (ODP-149)

The 25 BioGuardia tables (23 table contracts and one `export_manifest` per source) are drop tables: `DedupPolicy.drop` (`silver/bioguardia_ops.py`, `silver/bioguardia_finance.py`) sends them to `silver/drops.py` and `silver/drop_plan.py` instead of the generic replace or merge. Each is `INCREMENTAL_MERGE` and merge-on-read (delete, merge and update modes). Only `medallion_build silver` writes them: the Silver CLI prints a note and skips them, because a drop table needs a planned batch.

- **Drops in force.** An execution `<date>-v<N>` is whole when its source's `export_manifest` object is in Bronze; Bronze promotes the manifest after every table of the drop. An object waits until its drop is whole, so a change table never merges without the same drop's `deleted_records`. An execution is in force when no whole drop of the same date has a higher version: version 2 supersedes all of version 1. A superseded object adds no row and is still recorded as applied. Every drop table is planned on every refresh, pending or not, so an object that waited is picked up when its manifest arrives.
- **New columns.** `_export_version` (`BIGINT`, from the execution id) on every table, and `_event_day` (`DATE`) on change and append tables: the agency's local business day (`-03:00`) of the table's event column (Filipe, 2026-12-10). A drop timestamp must carry its offset (`TimestampStyle.OFFSET_REQUIRED`); text without one becomes NULL, is counted as a `cast_null`, and since ODP-158 is flagged at landing as `type_mismatch`, so the row has `_quarantined = true`. Landing and Silver use the same [parse rule](data-contracts.md). Such a row has a NULL `_event_day` when the field is the event column. Silver built before ODP-158 needs the steps in [landing a drop again](#landing-a-drop-again-odp-158).
- **Snapshot** (`reserves`, `zones`, `staff`, `devices`, `species`, `citizen_reporters`): the latest execution in force by `(date, version)`, never by landing time. A `MERGE` updates each row to the execution's row, inserts new keys and deletes keys the execution lacks (`WHEN NOT MATCHED BY SOURCE`). A late execution of an older date is recorded and changes nothing. The volume guard compares the new execution with the one applied before.
- **Change** (`incremental_window`: `patrols`, `incidents`, `citizen_reports`, `infraction_notices`, `deforestation_alerts`, `planting_lots`, `soil_lab_results`): one row per key, the greatest by `updated_at` (NULL lowest), then date, version, object key and record index. The guarded `MERGE` replaces a row only with a greater one. `deleted_records` deletes a key of `patrols`, `incidents` or `citizen_reports` whose Silver `updated_at` is at or before the tombstone's `deleted_at`; a late older row of a deleted key is never inserted, a row newer than the tombstone stays, and a tombstone of a key never seen does nothing. `deleted_records` is written before the change tables in every refresh.
- **Supersede in a change table** (Filipe, 2026-12-10): a key whose Silver row came from a superseded execution, or that a superseded version-1 tombstone deleted and version 2 does not, goes back to its greatest row among the executions in force, or leaves Silver when none has one.
- **Append** (the other ten tables and both manifests): partitioned by `_event_day`. One row per key; the first export date wins, version 2 replaces version 1 of its date, and the lowest record index wins within a file. The `MERGE` matches on the key and `_event_day`, so it reads only the batch's day partitions. A superseding batch takes every key whose Silver row came from a superseded execution and ranks it again over the executions in force: the key goes back to its first row there (a later date may hold a copy), or leaves Silver when none has one. Each such batch therefore names the executions in force. `fine_payments` uses `paid_on` (Filipe, 2026-12-10).
- **Changed days.** Before the `MERGE`, `silver_audit.changed_days` (`run_label`, `source_id`, `dataset`, `scope`, `event_day`, `recorded_at`) records a superset of the event days the write can change, so a retry after a committed `MERGE` loses no day. A snapshot records `scope = 'table'`. Gold (ODP-103) reads it.
- **Rebuild.** `--full-rebuild`, the first write, or an applied object that Bronze no longer holds with the same ETag replaces the table from every object in force (a snapshot from its latest). A Spark test (`tests/integration/lakehouse/test_bioguardia_silver_rules.py`) shows the merged tables equal that replace, every column, `EXCEPT ALL` both ways, for each change type, and that a re-run of the last batch changes nothing.
- **Checks** (`lakehouse/drop_checks.py`, Trino). Per batch of applied objects in force: append, Silver has one row per key in the batch's day partitions and every batch key once; change, each batch key is in Silver at most once, present unless a tombstone deleted it, not older than the batch, and no Silver row is at or before its key's tombstone; snapshot, Silver rows equal its keys equal the latest execution's keys. Every table: no Silver row comes from an execution out of force (the snapshot's in force is its latest execution, so a row the `MERGE` failed to restamp shows). A full check of an append table also counts rows against keys over the whole table. Identifiers are double-quoted, since the manifest's key column is `table`.

Limits: the change `MERGE` and its check read the whole Silver change table and the table's tombstones, which grow with distinct keys (Q3, Filipe 2026-12-10). An append key redelivered on another date under another event day would be a second row when the dates arrive in separate batches, and one row when they arrive in one batch; the batch check cannot see it, the full key check finds it, and the generator never produces one (0 in the probe). A version 2 that lacks a whole table version 1 had leaves version 1's rows of that table. The out-of-force check flags them only once the table has another applied execution in force (a later date); until then nothing runs for it. The generator re-delivers every table. A tombstoned key that survives (its row is newer) is listed in `changed_days` again on each change batch, a superset that costs Gold a re-read of that day. A superseding append batch ranks its revert keys over every Bronze execution in force, so it reads the whole Bronze table: 31.2M rows and 134 s for `acoustic_detections` at scale 0.1 after seven drops, against 39 s for a normal batch (ODP-149 live check, [epic report](../epics/bioguardia-ingest.md#reports)).

### Landing a drop again (ODP-158)

A change to landing's validation rule does not reach drops that are already in raw: their quarantine sidecars hold the old findings, and incremental Bronze skips an execution it has registered, so a Silver rebuild alone changes nothing. ODP-158 added `type_mismatch` for a timestamp or date that does not parse, ODP-188 added `out_of_range` for a number outside its contract field's range, ODP-189 added `missing_reference` for a species or zone id that is not in the same drop's `species` or `zones` file, and ODP-196 extended `out_of_range` to dates and timestamps. Only BioGuardia drops landed before one of them need the steps below. Each drop must still be in `odp-landing`.

1. Land each export date again, for `bioguardia_ops` and for `bioguardia_finance`. Without `--export-version` this lands the newest released version of the date. The raw files keep their bytes and ETags; the sidecars are rewritten. The sidecars of a superseded version 1 stay as they were, and nothing reads them.

   ```bash
   set -a; . ./.env; set +a
   docker compose --profile lakehouse run --rm -T -e ODP_LANDING_BUCKET spark \
     python -m open_data_platform.ingestion.bioguardia.landing land \
     --source bioguardia_ops --export-date 2026-10-01 --lookback-days 0
   ```

2. Run `make live-rebuild`. It fails on a source without raw data, so that it never empties a table. On a stack that holds only the BioGuardia sources, run the steps one by one instead: `bronze`, `bronze-checks`, `silver`, `silver-scd2`, `silver-checks`, `stage-quarantine`, with the two checks and then a plain `dbt-build` through `medallion_build`, and the other four through `scripts/odp_158_bioguardia_rebuild.py` with `--full-rebuild`:

   ```bash
   docker compose --profile lakehouse run --rm -T spark python - bronze --run-label reland \
     --full-rebuild < scripts/odp_158_bioguardia_rebuild.py
   docker compose --profile lakehouse run --rm -T spark \
     python -m open_data_platform.lakehouse.medallion_build bronze-checks --run-label reland
   ```

3. Rebuild the reconciliation tables, because their append rows are computed once per execution:

   ```bash
   docker compose --profile lakehouse run --rm -T --entrypoint bash spark -c \
     "python -m open_data_platform.lakehouse.dbt_exec build --full-refresh \
      --select path:models/bioguardia_reconciliation --exclude tag:reconciliation test_type:unit \
      --project-dir /opt/odp/repo/dbt --profiles-dir /opt/odp/repo/dbt \
      --target-path /tmp/dbt-target --log-path /tmp/dbt-logs"
   ```

Keep `transform_lakehouse` paused from step 1 to step 3. An ordinary refresh in between stages the new sidecars but not the Bronze reasons, so Gold would report a violation for a row that Silver still holds with `_quarantined = false`. Landing one old date again by hand, or clearing its landing task, does the same until the rebuild. Before step 1, Gold reports a row whose event time did not parse as `event_time_unparsed`, a survival value outside 0 to 100 as `survival_pct_out_of_range`, and no other value or date outside its range nor any missing species or zone.

## SCD Type 2 (ODP-96)

The five BioGuardia master tables (`devices`, `staff`, `species`, `reserves`, `zones`) get Type 2 history in `silver.bioguardia_ops__<entity>_scd2`. Silver's snapshot tables hold only the latest execution, and a refresh with several new drops skips the ones in between, so the history comes from the Bronze executions.

ODP-96 is delivered in three parts (Filipe, 2026-12-17):
- the rules, ODP-173: `lakehouse/silver/scd2.py`, pure Python, unit-tested in CI;
- the Spark writer and the tables, ODP-174;
- the refresh wiring, the checks and the live evidence, ODP-96.

The tables exist since ODP-174 (writer below). Since ODP-96 every refresh writes them (`silver_scd2` in `transform_lakehouse`, the `silver-scd2` step of `make live-refresh`), and `silver-checks` checks them ([refresh and checks](#refresh-and-checks-odp-96)).

Each version has the key, the tracked columns, the source `updated_at`, `valid_from` (inclusive), `valid_to` (exclusive; NULL is open), `is_current`, and `_written_execution`, the last execution that wrote the row. `updated_at` is write lineage too: the source `updated_at` of the last row that set any of the version's values, the newer one when two versions merge.

| Table | Dated groups (column that dates them) | Undated groups |
| --- | --- | --- |
| `devices` | calibration: offset, gain, `calibrated_at` (`calibrated_at`); status: status, `status_changed_at`, `decommissioned_on` (`status_changed_at`) | placement: zone, reserve, lat, lon; registry: type, model, `installed_on`, firmware; `power_source` (backfilled, below) |
| `staff` | assignment: reserve, team, `assignment_effective_from` | role; status. No other column is read, so no PII enters |
| `species` | assessment: status, `assessed_on` | the reference attributes |
| `reserves` | manager (`manager_assigned_on`); area (`area_revised_on`) | the other attributes |
| `zones` | fire-risk class (`risk_assessed_on`, which dates the class and is not tracked, since it moves on every 1st) | the other attributes |

Rules:

- **Window.** An execution's window runs from the end of the latest applied export date before its own to the end of its own, at `-03:00`. A version 2 shares the window of the version it supersedes, so its changes, closes and first sights land where its version 1's did. `is_current` is `valid_from <= end < valid_to` for the end of the latest applied date.
- **Change.** A group whose values differ from the key's last version is a change, effective at its dated column (a date is 00:00 at `-03:00`). An undated group, or a dated group whose column is empty, takes `updated_at` when it falls inside the window, else the window start.
- **Apply.** A change sets its group's columns on every version from its effective time on. It splits the version that holds that time and merges neighbours that end up equal. So a late change opens its version at its effective time and shortens the previous one, and a change of another group entered in between keeps its own columns. A time before the key's first version is clamped to that version's start.
- **Future.** A change dated after the window is a pending version, current once a run's window reaches it. Each run rewrites every key that has a version starting or ending in its window, changed or not, so the flip is never left stale.
- **Delete.** A key the snapshot lacks has its open version closed at the window start, and its pending versions are removed. A version 2 of the first date has no window start: a key it drops never was, and all its versions are removed. A key back exactly where its life closed (a version 3 restoring what a version 2 dropped) resumes that life instead of opening a new one.
- **First sight.** A new key opens one version at the latest of the window start and its dated effective times. In the first execution ever there is no window start, so the first version starts at the latest dated effective time, or `updated_at` when there is none. A reading from before it has no version (Filipe, 2026-12-17).
- **No version.** A repeated snapshot, a version 2 equal to the version it supersedes, or a change to an untracked column adds nothing. An execution in force at or behind the watermark is not applied and is reported. The watermark is the greater of the audit's last applied execution and the table's greatest `_written_execution`, so a retry after a committed write re-applies nothing older.
- **Backfill.** `devices.power_source` (schema version 2) getting its first value in a device's life is set on every version of that life, so it adds no version. Once the life held a value, every change is versioned, a recorded empty included: solar, then empty, then grid gives three versions, and an as-of read on the empty day returns empty.
- **Defects.** The duplicate survivor is the one Silver keeps, and flagged or invalid values are versioned as recorded, as flagged rows stay everywhere else.

`derive_versions` defines the same versions declaratively: for each key and group, the value at time `s` is the value of the last-entered change dated at or before `s`, and versions are the maximal intervals with one tuple inside the key's existence. Property tests (`tests/unit/lakehouse/test_scd2.py`, all five tables, 300 random histories each, with deletes, returns, reverts, missing days and versions 2 and 3) check that the incremental path equals it, applied one execution at a time, in two runs, or from nothing. The oracle defines values, spans and `is_current`; the write lineage (`updated_at`, `_written_execution`) depends on the order of merges, so the tests compare it between incremental runs only. The oracle shares the per-row helpers (`change_time`, `first_sight_start`, `is_backfill`) with the incremental path, so those rules are covered by the case tests, not by the property tests.

The rules read only the spec's columns, and a snapshot row must carry all of them (NULL is a value): a missing column raises instead of reading as empty. A schema-1 execution has no `power_source`; the writer passes it as NULL, as Bronze reads it since the column was added.

The as-of join is `as_of_join_sql`: `d.<key> = f.<key> AND f.<ts> >= d.valid_from AND (d.valid_to IS NULL OR f.<ts> < d.valid_to)`. It renders unquoted identifiers only, so Spark (ODP-99) and Trino read the same text.

### Writer (ODP-174)

`medallion_build silver-scd2` (`make live-scd2`; `REFRESH_FLAGS=--full-rebuild` rebuilds) writes a plan file of the whole executions in force and their Bronze objects, then runs one Spark application, `docker/spark/scd2_job.py` (`lakehouse/silver/scd2_spark.py`), for the five tables. The SQL comes from `lakehouse/silver/scd2_writer.py`; the rules stay in `scd2.py`. Per table:

1. **Plan.** The watermark is the greater of the audit's last `applied` execution and the table's greatest `_written_execution`, both parsed, so `-v10` sorts after `-v2`. Executions in force after it are the run's steps; those at or behind it are `behind`.
2. **Read.** Bronze rows of the steps' executions go through the same typed and ranked SQL as a Silver drop, ranked per execution (`drops.render_snapshot_history_sql`), and are cached once. A step whose Bronze has no row fails the table before any write, unless `--allow-volume-drop bioguardia_ops.<entity>` applies the empty snapshot (Filipe, 2026-12-17).
3. **Diff in Spark.** Only these keys reach the driver: a key whose tracked values or presence differ from its last stored version at the first step; a key whose read columns or presence differ between two consecutive steps; a key with a stored version starting or ending in the run's span (pending versions, closes). The driver gets their stored versions, their rows at the first step and the changed rows of the later steps, rebuilds each step's snapshot for them, and applies `apply_history`.
4. **Write.** One `MERGE INTO` on `(key, valid_from)` per table: an upsert per changed version, a delete per removed one, nothing when no version changed. `--full-rebuild` ignores the watermark and writes one `CREATE OR REPLACE TABLE … AS SELECT` from every execution in force.
5. **Audit.** Then one `MERGE` into `silver_audit.scd2_applied` (`run_label`, `source_id`, `dataset`, `execution_id`, `outcome`, `keys_rewritten`, `recorded_at`): an `applied` row per step with the keys it rewrote, and a `behind` row per execution in force not applied. A retry after a table commit and before its audit row re-reads the table's `_written_execution` and writes nothing. A table with no commit (dropped and recreated, or whose runs so far wrote nothing) ignores the audit's watermark and re-applies every execution in force, as a full rebuild would; its result line says `audit_ignored`.

Rows reach Spark as DataFrames (`createDataFrame`), never as SQL text, and the job prints counts only. The tables are Iceberg format 2, merge-on-read and unpartitioned, since they hold one row per key and version (sizes in the epic's report). Their old files and delete files stay until snapshot expiry and compaction (P5-07), like the other Silver tables.

Limits:
- Two changes inside one window keep only the end-of-window state. The window is wider than one day when a drop is missing.
- An undated change gets the window start when its `updated_at` does not move (firmware).
- A staff member first seen with a future assignment has no version before that date.
- A version 2 of an older date than the watermark is not applied, so a full rebuild, which includes it, can differ for the window it fills.
- A one-day defect value (an orphan zone, an invalid latitude) is a one-day version.
- A run is five table commits, not one transaction: a failed table leaves the tables before it written and audited, and the next run resumes the rest.
- A version 2 of the first export date has no window start, so its run sends every stored key to the driver.
- An allowed empty first snapshot commits nothing, so later runs re-apply it and need `--allow-volume-drop` for that table again until it has a row.
- A table emptied by a `DELETE` from outside the job keeps its commits, so the watermark holds and it stays empty until `--full-rebuild`.
- The only volume guard is an empty snapshot. A truncated export is applied and closes the open version of every key it lacks; Silver's `min_row_ratio` check does not run here.
- A full rebuild collects a table's every version into the driver (2 GB by default); the largest, `devices`, has 3,724 at scale 0.1 after five drops. Nothing bounds or logs it as the scale grows.
- After a retry, executions applied by the committed attempt but not audited are recorded as `behind`, not `applied`. The table is right; only the audit's outcome is off.

### Refresh and checks (ODP-96)

`transform_lakehouse` runs `silver_scd2` after `silver` and before `silver_checks` (`none_failed`, the `lakehouse_gold` pool, 2 retries); `make live-refresh` and `make live-rebuild` run the same step. `medallion_build silver-scd2` (`_silver_scd2`, `silver/scd2_checks.py`):

1. **Bronze gate.** The step fails while a Bronze check of the five master tables or of the ops `export_manifest` is open, as `silver` does for its datasets.
2. **Watermark gate.** Per table, it reads through Trino what the job reads before planning: the audit's `applied` executions, the table's distinct `_written_execution`, and its snapshot count. It plans with the job's `plan_table` and the job's rule for a table with no commit. No table with an execution to apply: no Spark (a Spark start costs about 13 s). A table Trino cannot read (missing, no audit yet, Trino down) counts as waiting, so the job decides. `--full-rebuild` skips the gate.
3. **Checks opened.** Before the job, the step opens a Silver check for each of the five tables (`lakehouse_state.layer_checks`, dataset `<entity>_scd2`, scope full), so a job killed after some commits leaves them open. Without the job, it opens the check of each table whose Silver snapshot table has an open check: Silver applied a new execution, and the check then proves the gate was right to skip.
4. **Task state.** The step ends "ran" when the job ran or any Silver check is open, so `silver_checks` (which runs only after its upstream succeeded) is never skipped over an open check; "skipped" only with nothing to write and nothing to check. The schedule never passes `--allow-volume-drop`: an empty snapshot fails the task on every refresh until `make live-scd2 REFRESH_FLAGS="--allow-volume-drop bioguardia_ops.<entity>"` applies it.

`silver-checks` runs, per open Type 2 check, Trino counts that must be 0:
- every version has `valid_from` and ends after it starts; `(key, valid_from)` is unique;
- no two versions of a key overlap;
- `is_current` equals `valid_from <= end < valid_to` on every row, `end` being the end of the table's watermark date; at most one current row per key;
- the open versions equal the Silver snapshot table on the key and the tracked columns, `EXCEPT` both ways: every Silver key has one open version holding its latest values, and no key Silver dropped is open.

Before these, the check plans the table over the executions in force and fails if any is past the watermark ("behind"). A failed check stays open, runs again on the next refresh, and holds Gold like every open check (`require_gold_inputs_checked`), although no Gold model reads the Type 2 tables until ODP-175. `is_current` and "behind" use `plan_table`, the writer's own code, so a bug they share passes both; the comparison with Silver, which comes from Silver's own `MERGE`, and the live reference are the independent proofs. Each check passes on a correct fixture and finds a planted defect (`tests/integration/lakehouse/test_scd2_checks_trino.py`). The run state of each task outcome is pinned with `dag.test()` (`tests/unit/infrastructure/test_transform_run_state.py`): a failed `silver_scd2` fails the run and leaves `record_storage` `upstream_failed`.

Limits:
- A failed `silver_scd2` stops `silver_checks` and Gold for every source in that run, as a failed `silver` does.
- The gate reads the tables' state twice (gate and job). Only one writer runs at a time (the pool and `max_active_runs=1`), so the two reads see the same state.
- "Behind" runs only when a check is open. A gate that wrongly skipped while Silver also failed to apply the new execution is caught on the next refresh that opens the check; that refresh fails anyway on the Silver failure.
- The checks compare only the open versions with Silver. A closed version lost or changed is not caught by a refresh check; only the reference comparison of a live check finds it.
- A table whose first snapshot is empty, applied with `--allow-volume-drop`, has no commit, so its check reports it behind after every job and holds Gold until the entity has its first row.
- A table Trino cannot read counts as waiting, so a broken Trino login starts Spark on every refresh; the step prints the error type per table and does not fail on it.

## Split by source

Bronze uses one generic promotion path. Silver is **one module per `source_id`** under `open_data_platform.lakehouse.silver`. Each module owns cast style, JSON expansion, and survivor rules for its datasets. Gold schemas stay separate (seven business schemas in [Gold model design](gold-model-design.md)); Silver tables remain keyed by source and dataset so Airflow (P3-03) can schedule sources independently. DAGs must call the package CLI; they must not reimplement transforms.

| Module | `source_id` |
| --- | --- |
| `olist_brazilian_ecommerce` | Olist e-commerce CSVs |
| `olist_marketing_funnel` | Olist funnel CSVs |
| `olist_synth_cdc` | Windowed PostgreSQL extracts |
| `dummyjson_products` | DummyJSON product pages (JSON expanded) |
| `demo_storefront` | Generated clickstream |
| `ibge_localidades` | IBGE municipalities |
| `bioguardia_ops` | BioGuardia operations daily drops (ODP-149) |
| `bioguardia_finance` | BioGuardia finance daily drops (ODP-149) |

## Table

One Iceberg table per contract, namespace `silver`, name `{source_id}__{dataset}`, format version 2, JDBC catalog from P2-02. Location:

```text
s3a://{ODP_WAREHOUSE_BUCKET}/silver/{source_id}/{dataset}
```

Spark writes. Trino reads `iceberg.silver.{table}`. `spark.sql.caseSensitive` stays true. Quote mixed-case, hyphenated, and reserved names in Trino. The Spark script drops and recreates the Silver table so schema changes (for example JSON expansion) apply on the next live run.

## Typing

Contract logical types become Iceberg types. Metadata columns (`source_id`, `execution_id`, `_ingestion_ts`, `raw_object_key`, `record_index`, `dt`) stay `STRING`. Since P3-07 every table also has `_quarantined BOOLEAN` and `_quarantine_reasons STRING`, from the Bronze sidecar column ([quarantine handling](#quarantine-quality-counts-and-volume-guard-p3-07)).

| Contract | Iceberg |
| --- | --- |
| `string` | `STRING` |
| `integer` | `BIGINT` |
| `number` | `DOUBLE` |
| `decimal` (`precision`, `scale`) | `DECIMAL(p,s)` (P3-18) |
| `boolean` | `BOOLEAN` |
| `timestamp` | `TIMESTAMP` |
| `date` | `DATE` |
| `json` (default) | `STRING` unless the source module expands it |

Casts use Spark `TRY_*` helpers. A failed cast becomes null; the row remains if the partition key is still non-null. Since P3-07 each such NULL is counted per column (`cast_null`), and each row dropped for a null key is counted (`null_key_dropped`), in `silver_audit.quality_counts`. Olist CSV timestamps use `yyyy-MM-dd HH:mm:ss` first. ISO sources parse ISO-8601 text. Closed-deal booleans accept `True` / `False` text.

A `decimal` cast runs only on plain text that fits as written: `CASE WHEN col RLIKE '^-?(0|[1-9][0-9]{0,9})([.][0-9]{1,2})?$' THEN TRY_CAST(col AS DECIMAL(12,2)) END` for `(12,2)` (`decimal_sql` in `silver/common.py`). A plain Spark cast rounds `'9.999'` to `10.00`; the guard makes that value NULL, like any other failed cast, so Silver never holds a number the source did not send. The same value is a `type_mismatch` finding at ingestion ([data contracts](data-contracts.md#money-p3-18)). Old PostgreSQL raw objects carry the float text of an amount (`10.5`) and new ones its exact text (`10.50`); both cast to the same `DECIMAL`, so a window extracted before and after P3-18 does not change a row.

### DummyJSON JSON expansion

`dummyjson_products` only maps which nested fields expand. Shared Spark SQL helpers
(`timestamp_sql`, `json_path_*`, `json_array`, `json_typed`) live in
`lakehouse.silver.common` so other sources can reuse the same casts.

`dummyjson_products.products` replaces nested Bronze JSON strings with typed columns (product grain unchanged):

| Bronze field | Silver |
| --- | --- |
| `tags` | `ARRAY<STRING>` |
| `dimensions` | `dimensions_width`, `dimensions_height`, `dimensions_depth` (`DOUBLE`) |
| `meta` | `meta_created_at`, `meta_updated_at` (`TIMESTAMP`), `meta_barcode`, `meta_qr_code` (`STRING`) |
| `images` | `ARRAY<STRING>` |
| `reviews` | `ARRAY<STRUCT<rating, comment, date, reviewerName, reviewerEmail>>` |

## Deduplication

Default survivor: last valid row by `_ingestion_ts`, `execution_id`, `raw_object_key`, then numeric `record_index` (all descending). “Valid” means every partition-key column is non-null after casting.

Before deduplication, Silver selects Bronze rows by the contract `update_pattern` (P3-12): the latest complete execution for `snapshot` and `full_refresh`, every complete execution for `append_only`, and every window for `incremental_window`. The rules and the completion marker are in [Data contracts](data-contracts.md#update-patterns-p3-12).

| Dataset rule | Policy |
| --- | --- |
| Contract `primary_key` | `ROW_NUMBER` partitioned by those columns |
| `order_reviews` | Key is `(review_id, order_id)` (contract v2) |
| `geolocation` | No primary key. Collapse **identical payload rows** only; do not collapse by ZIP prefix |
| `olist_synth_cdc.*` | Order by `updated_at` first (overlapping extract windows) |
| `demo_storefront.clickstream` | `append_only` (P3-12): partition by `event_id`; the first ingested row wins (ascending order), because events are immutable |

The write is a full-table overwrite. There is no `MERGE` and no exactly-once claim.

## Quarantine, quality counts, and volume guard (P3-07)

One Silver script per dataset now runs, in order:

1. The guard that a complete execution exists (`snapshot`, `full_refresh`, `append_only`).
2. The volume guard (`snapshot`, `full_refresh`): the latest complete execution must hold at least `min_row_ratio` of the previous one's Bronze rows, or `assert_true` fails with both counts. `--allow-volume-drop SOURCE.DATASET` skips it for one run.
3. A temporary view of the typed Bronze selection, with one boolean per typed column that is true when the source text was present and the cast returned NULL.
4. The `CREATE OR REPLACE TABLE` from that view. A `quarantine_exclude` dataset also filters `NOT _quarantined` before `ROW_NUMBER`.
5. One `MERGE` into `silver_audit.quality_counts` (`run_label`, `source_id`, `dataset`, `column_name`, `metric`, `row_count`, `recorded_at`) from the same view. The table is created on first use at `s3a://{ODP_WAREHOUSE_BUCKET}/silver_audit/quality_counts`. Since P3-08 the `ON` clause fixes the target to the run and dataset and there is no `WHEN NOT MATCHED BY SOURCE` clause, so a write adds one file and does not rewrite the table. Before, each write scanned and rewrote the whole table (measured 2026-11-23: 153 to 256 rows scanned within one rebuild, one file removed per commit). Iceberg truncates the `run_label` bounds to 16 characters, so files are pruned by dataset, not by run: the files one dataset's write scans still grow by one per run until compaction (P5-07).

The metric definitions and the per-source policy are in [Data contracts](data-contracts.md#silver-handling-of-quarantined-records-p3-07). The Silver checks add, per dataset, one statement that the latest run's counts cover every metric, and for an exclude dataset one statement that no `_quarantined` row is in Silver; the relation check leaves excluded rows out of the Bronze groups.

The replace and the counts are two commits. A failure between them fails the script: the new Silver snapshot stays, the dataset stays pending, and the next refresh writes the table and the counts again. The view is read twice; Bronze is written only by the earlier step of the same refresh, so both reads see the same snapshot.

### Pipeline design checklist (P3-07)

| Question | P3-07 answer |
| --- | --- |
| Change type | `update_pattern` semantics unchanged. `snapshot` and `full_refresh` gain the volume guard. Exclusion or flag applies to every pattern. Bronze gains `_quarantine_reasons`, Silver `_quarantined` and `_quarantine_reasons` |
| Window and watermark | Unchanged. The guard compares the two latest complete executions in Bronze |
| Re-run and backfill | The same run writes the same table and replaces its own counts (`MERGE` on the run key). `--full-rebuild` re-reads every sidecar with its raw object |
| Deletes | Unchanged (P3-12). An excluded record leaves Silver and Gold metrics; it stays in raw, the sidecar, Bronze, and the Gold findings |
| What a run reads | Bronze reads one sidecar GET per promoted object (404 when clean). Silver reads what it read before (review R11 stays with P4-04) |
| Reader view | The Silver replace is still one commit. A guard failure happens before it, so readers keep the previous snapshot |
| Ownership and concurrency | Spark Silver writes `silver_audit.quality_counts`; `transform_lakehouse` runs one at a time |
| Trigger | Unchanged |
| Failure | A guard or cast failure fails the `silver` task, leaves the table and the pending flag, and the next refresh retries. A sidecar that does not parse fails that Bronze object before staging |
| Evidence | Live run below: full rebuild, a planted invalid event excluded and counted, a flagged Olist dataset, a truncated snapshot stopped by the guard and then accepted with the flag, a reprocessed record, and a refresh with no new data |

## Live run vs unit fixtures

| Mode | Command | Data |
| --- | --- | --- |
| **Live run** | `make live-silver` | The Silver datasets pending after Bronze and the SCD2 tables (`make live-rebuild` for all) |
| **Unit fixtures** | pytest + `lakehouse.fixtures` | Synthetic payloads only |

```bash
make live-bronze   # prerequisite: full Bronze from odp-raw
make live-silver
```

Each live check is one Trino statement that returns `ok` or `mismatch`. Primary-key datasets compare the Silver row count with the count of Bronze groups whose partition keys are not null, using the same key list as the Spark dedup. Geolocation compares distinct payload columns. DummyJSON rows must carry `dimensions_width`, `meta_barcode`, and at least one tag. Cart and purchase events must have a product id; a page view may omit it. The expected value is `ok`, not a pinned size.

Per source:

```bash
uv run python -m open_data_platform.lakehouse.silver \
  --source demo_storefront \
  --sql-out .local/silver-sql
```

## Result (2026-11-23, P3-07)

`make live-rebuild` wrote 18 Silver tables and passed 43 Silver checks (18 relation, 18 quality-count, 5 exclusion, 2 shape); 101 quality-count rows, all zero. A planted clickstream execution was excluded and counted (`cast_null` 1, `null_key_dropped` 1, `quarantine_excluded` 2), a 30-of-194 DummyJSON execution failed the volume guard with Silver left at 194, and a corrected rerun re-entered Silver. Detail: [status log](../history/status-log.md).

## Result (2026-11-05 full-data live)

`make live-silver` after the full Bronze live (`WriteMode.FULL_OVERWRITE`). Trino matched 22/22 checks for that run: geolocation 738_332 after identical-row dedup; DummyJSON 194 with expanded `dimensions_width` / `meta_barcode` / `tags`; olist_synth_cdc survivors 2/2/2/3; clickstream null `product_id` 16. Those figures describe the 2026-11-05 snapshot. Chronological note: [status log](../history/status-log.md).

## Pins

Same Spark, Iceberg, JDBC, and Trino pins as [catalog and query](phase-2-catalog-query.md).

## Limitations

- Each replace adds a snapshot and leaves previous Parquet files in the bucket until P5-07 expires them.
- CI does not start Compose. Unit tests cover SQL text, policies, and expansions.
- D-012 is `approved` after Gold tables exist ([Gold layer](gold-layer.md)). Grain and mart rules are in [Gold model design](gold-model-design.md). Gold reads these Silver tables via dbt-trino. A later port of this Silver SQL into dbt is a note in that design, not a change to this writer.
- Quality and reconciliation tests are in [Gold layer](gold-layer.md). The 2026-11-11 run is [Phase 2 live run](phase-2-live-run.md). Orchestration is Phase 3.
