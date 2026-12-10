# ADR-0024: Incremental lakehouse refresh

| Field | Value |
| --- | --- |
| Status | `approved` |
| Date opened | 2026-11-20 |
| Date decided | 2026-11-20 |
| Owner | Platform architect |
| Index ID | D-024 |
| Related issues | P3-13; builds on P3-11 (atomic replace) and P3-12 (update patterns); P3-14 records the live run |
| Supersedes | The `FULL_OVERWRITE` default of `lakehouse/write_mode.py` (P2-03 / P2-04) |
| Superseded by | — |

> **R1-03 (2026-11-27):** the source `postgres_oltp` is now `olist_synth_cdc`, the PostgreSQL schema `oltp` is now `olist_synth`, and the Gold schema `oltp_operations` is now `olist_synth_operations` (with `_olist_synth_` model names). This record keeps the names of its date.

## Context / problem

Until P3-13 every lakehouse refresh rebuilt every Bronze table from every raw object, in one Python process that held each dataset's rows in memory, then rebuilt every Silver table and every Gold model. The work of one refresh grew with total raw history, not with what was new. Three more defects came with it:

- Bronze staging used a fixed key (`bronze/_staging/{source_id}/{dataset}/rows.jsonl`), so a `make` run and an Airflow run overwrote each other's staging.
- Only `ingest_postgres_oltp_daily` started the transform, through a `TriggerDagRunOperator`. A catch-up of N missed days queued N full rebuilds. The other ingestion DAGs started nothing.
- A refresh with nothing new still rewrote every table.

## Decision

1. **Promotion registry.** PostgreSQL schema `lakehouse_state` in the Iceberg catalog database (`ICEBERG_CATALOG_DB`). Table `bronze_promotions` has one row per raw object promoted into Bronze, keyed by `raw_object_key`, with its ETag, row count, run label, and time. A raw object is new when its key is absent or its ETag differs.
2. **Bronze appends new objects (`WriteMode.INCREMENTAL_APPEND`).** Only data objects of a **complete** execution (a valid `_COMPLETE` marker, P3-12) are promoted. An incomplete execution waits for its marker, and Bronze never sees an execution that will never get one; its raw objects stay auditable. Markers are read only for executions that hold a new object, so a refresh with nothing new reads no object body.
   - One `MERGE INTO bronze.{table}` per dataset inserts the staged rows whose lineage (`raw_object_key`, `_raw_etag`, `record_index`) is not already in the table. It is one Iceberg commit. `_raw_etag` is a new Bronze-only column; Silver does not carry it.
   - When a registered key has a new ETag (same execution identity re-ingested), the same `MERGE` deletes that key's old rows (`WHEN NOT MATCHED BY SOURCE AND raw_object_key IN (…) THEN DELETE`). Object keys are layout paths; no row value enters the SQL.
   - The registry is written **after** Spark commits. A crash in between leaves the objects unregistered; the retry stages them again and the `MERGE` inserts nothing for rows already present.
3. **Streaming.** Objects are read one at a time. Each object's rows are appended to a local JSONL file in the run's work directory, which is uploaded with a managed (multipart) upload. At most one raw object is in memory.
4. **Per-run staging.** Staging keys and work directories carry the run label: `bronze/_staging/{run_label}/{source_id}/{dataset}/rows.jsonl` and `gold/_staging/{run_label}/gold_staging/quarantine_findings/rows.jsonl`. Airflow passes its run id. Make passes `make-<UTC timestamp>`, one per invocation. Bronze staging is deleted after the dataset is registered.
5. **Pending layers.** `lakehouse_state.pending_layers` holds a Silver flag per dataset and one Gold flag (one Gold flag per Silver dataset since ODP-147; see the amendment below). Registering new objects marks the dataset pending for Silver in the same transaction. A successful Silver write clears its flag, if the flag was not re-marked during the write, and marks Gold pending in the same transaction. A successful `dbt build` clears the Gold flag. A failed or skipped layer therefore runs on the next refresh even when no new raw object arrives.
6. **Silver** rebuilds only the datasets pending for it. Each rebuild is the P3-11 `CREATE OR REPLACE TABLE … AS SELECT` over the rows P3-12 selects (`WriteMode.FULL_OVERWRITE` per dataset). Amended by ODP-133 (2026-12-09, below): an `INCREMENTAL_MERGE` dataset merges only the Bronze objects it has not applied.
7. **Gold** (quarantine staging and `dbt build`) runs only while Gold is pending. It stays a dbt full table build; see Evidence for the measured duration. Since ODP-147 it builds only the models downstream of the pending Silver datasets (amendment below).
8. **No new data.** A refresh with no new raw object and nothing pending writes no table. `lakehouse_state.bronze_refreshes` records, per dataset and run, the objects listed, waiting for a marker, and promoted, the rows appended, and the table total. Every later step logs that it has nothing to do and exits with `--skip-exit-code`; Airflow maps that code to a skipped task.
9. **`--full-rebuild`** (`make live-rebuild`) rebuilds every Bronze table from all complete objects (`CREATE OR REPLACE`), replaces the registry rows of each dataset, rebuilds every Silver table, and runs Gold. It is for a contract version change, a Bronze schema change such as the new `_raw_etag` column, or recovery. It fails for a dataset with no complete execution instead of emptying the table. It is never the scheduled path. A dataset that the registry has never seen is bootstrapped the same way on its first refresh.
10. **Trigger.** Every ingestion DAG emits an Airflow Asset per raw source it lands (`odp-raw://{source_id}`) on success. `transform_lakehouse` is scheduled on any of them through `AssetTriggeredTimetable(…, batch_asset_events=True)` with `max_active_runs=1`: while a run is queued or running the scheduler defers the DAG, and one follow-up run consumes every queued event. This replaces the P3-04 `TriggerDagRunOperator`.

## Alternatives considered

| Option | Pros | Cons | Why not (if rejected) |
| --- | --- | --- | --- |
| Registry as an Iceberg table | No extra database | Every read from Python needs a Spark JVM or Trino. The registry write cannot share a transaction with the pending flags | Rejected for now. The registry write is guarded by the idempotent `MERGE`, so the store can move later |
| Registry as JSON manifests in the warehouse bucket | No database | Reading it lists every manifest, so it grows with history. No transaction across manifests | Rejected |
| Plain `INSERT INTO` for Bronze | Cheapest write | A crash between commit and registry write duplicates rows on retry | Rejected. `MERGE` makes the retry a no-op |
| Promote incomplete executions with a null completion time (P3-12 behavior) | Bronze holds every raw object | A partial page set enters Bronze. The incremental path would have to re-stamp rows when the marker lands | Rejected. Incomplete executions wait for the marker |
| `MERGE` into Silver for `incremental_window` / `append_only` | Silver work grows with new rows only | New SQL per pattern, plus late-row and delete semantics to prove | Deferred at P3-13. Adopted for `incremental_window` by ODP-133 (amendment below); `append_only` still rebuilds |
| Keep `TriggerDagRunOperator`, add one to each ingestion DAG | Explicit run ids | N upstream runs give N refreshes; the transform must know its producers | Rejected for Assets |

## Consequences and trade-offs

- **What a scheduled run reads.** Raw: one listing of each dataset prefix (metadata only, 1 000 keys per page; it grows with the number of keys), plus the bodies and markers of new objects. Registry: one indexed query per dataset. Bronze: the `MERGE` reads the match columns of the target table; see Evidence for what was measured. Silver: a pending `snapshot` or `full_refresh` dataset reads its latest complete execution; a pending `append_only` dataset re-reads the whole Bronze table of that dataset, a cost that grows with its Bronze history. Since ODP-133 a pending `incremental_window` dataset reads only its new objects (amendment below). Gold: a full dbt build whenever any Silver table changed; since ODP-147, only the models downstream of the Silver tables that changed.
- **Upgrade.** Existing Bronze tables have no `_raw_etag` column. The first refresh after this change bootstraps each dataset with a full rebuild, because the registry is empty. A `MERGE` against a table that the registry knows but whose schema lacks the column fails loudly; `make live-rebuild` is the fix.
- **Raw executions without a marker** (landed before P3-12) no longer enter Bronze. For a `snapshot` source, Silver already ignored them. For `postgres_oltp` (`incremental_window`) the local windows were re-extracted with new execution ids so that they carry markers (Evidence).
- **Concurrency.** Staging no longer collides. Two writers of the same Iceberg table still must not run at the same time; `make` targets and the DAG share the tables, the registry, and the Ivy cache ([one writer at a time](../architecture/phase-3-orchestration.md#one-writer-at-a-time)). The `lakehouse_gold` pool serializes the DAG's writes.
- **Checks.** `bronze-checks` compares each written Bronze table's `COUNT(*)` with the registry row total of that dataset. `silver-checks` covers only the Silver tables rebuilt in the run.

## Evidence / validation

Measured on the local stack on 2026-11-20. Full table: [Bronze layer, P3-13 result](../architecture/bronze-layer.md#result-2026-11-20-incremental-refresh-p3-13). Chronology: [status log](../history/status-log.md).

| Refresh | Raw objects / rows | Wall |
| --- | --- | --- |
| `--full-rebuild` | 28 / 1_565_638; Bronze 18, Silver 20, dbt 287 checks passed | 565 s |
| No new raw object | 0 / 0; no table written, every step skipped | 13 s (Airflow: 8.2 s, six tasks skipped) |
| One new daily window | 4 / 5; Bronze `MERGE` committed as `append` (1 file, 0 rewritten) | 151 s |
| Re-ingested object | 1 / 60 then 100; old rows deleted in the same `MERGE` | Bronze 16 s |

Asset coalescing: with Airflow 3.4's default `batch_asset_events=False`, four events gave four runs; with `batch_asset_events=True` and `max_active_runs=1`, three events that landed during a refresh gave one follow-up run. `dbt build` took 25–27 s per refresh, so Gold stays a full build. A `MERGE` into a large Bronze table (no new Olist release) was not measured.

Unit tests: `tests/unit/lakehouse/test_refresh.py` (bootstrap, no-op, new execution, incomplete execution, rewritten object, Spark failure and retry, full rebuild, Silver pending, Gold gate, skip exit code, planted value absent from SQL), `test_bronze.py`, `test_write_mode.py`, `test_reconciliation.py`, `tests/unit/infrastructure/test_dagbag.py` (Assets, batching, trigger rules).

## Revisit when

- A Silver `incremental_window` or `append_only` rebuild dominates refresh time (move to `MERGE`).
- The raw listing of one prefix becomes the bottleneck (add a per-dataset listing watermark or S3 inventory).
- The `dbt_build` duration dominates a refresh (name incremental models).

## Amendment 2026-12-09: incremental merge (ODP-133)

Point 6 changes for a dataset whose policy has `write_mode=INCREMENTAL_MERGE`. That mode requires `update_pattern = incremental_window`. Today it covers the four `olist_synth_cdc` tables.

- **Plan.** `lakehouse_state.silver_applied_objects` records each raw object key and ETag that a Silver write applied, in the same transaction that clears the pending flag. A refresh compares that set with `bronze_promotions`. The dataset is replaced (point 6 as before) on its first run, under `--full-rebuild`, or when an applied key is missing from the registry or has a new ETag. Otherwise it merges only the objects not yet applied. A dataset with nothing new runs no Spark.
- **Batch read.** The typed view reads Bronze with `dt IN (…) AND raw_object_key IN (…)`, built from the object keys' layout. No row value enters the SQL.
- **Merge.** The batch survivors go through the ODP-46 guarded `MERGE` builder, keyed by the primary key. The guard is the rebuild's full survivor order: `updated_at`, `_ingestion_ts`, `execution_id`, `raw_object_key`, `record_index`, with nulls lowest. A batch row replaces a Silver row only when it would have won the rebuild's ranking. So a merge equals a replace on the same Bronze, and re-applying a batch changes nothing. The quality counts of a merge run cover the batch.
- **Check.** The Silver check of a merge run compares the table with the snapshot stored when the previous check passed (`layer_checks.baseline_snapshot_id`), read with Trino `FOR VERSION AS OF`. It checks three things. First, Silver rows equal Silver keys, which equal the baseline keys plus the batch's keys. Second, every batch key is in Silver. Third, no excluded batch row reached Silver. With no baseline, or an expired one, it falls back to the full Silver-to-Bronze check.
- **Write mode.** `write_mode.py` keeps `FULL_OVERWRITE`, `INCREMENTAL_APPEND` (Bronze) and `INCREMENTAL_MERGE` (Silver), with an allowed set per layer. The `APPEND_ONLY` placeholder was removed: `append_only` Silver still rebuilds. Per-policy `table_properties` set Iceberg write properties, for example merge-on-read.
- **Not in this amendment.** Silver stays unpartitioned. Event-day partitioning, dynamic partition overwrite, `WHEN NOT MATCHED BY SOURCE` and batch deletes go to the BioGuardia Silver issue (ODP-149).

Evidence, 2026-12-09/10, on a worktree stack:

| Run | Silver write of the four `olist_synth_cdc` tables | Result |
| --- | --- | --- |
| Bootstrap, window [2026-10-01, 2026-12-01) | `full_overwrite`, reason `bootstrap`; full Silver check | 36 Silver checks passed; Gold 71 + 13 reconciliation passed |
| New window [2026-12-01, 2026-12-08): one update, one new order with its item, one seller update | `incremental_merge`, one object each; batch check | Silver step 67 s; 12 checks passed; rows as expected |
| Overlapping re-extract [2026-11-25, 2026-12-08) | `incremental_merge`; the same rows with newer lineage win the guard | 12 checks passed |
| Next day [2026-12-08, 2026-12-09), one status change | `incremental_merge` | 12 checks passed; Gold passed |
| No new data | No Spark, no table written | Silver and its checks skipped |
| Replace of the same four tables on the same Bronze, then Gold | `CREATE OR REPLACE` | `EXCEPT` both ways empty on the 4 Silver tables and the 13 `olist_synth_operations` Gold tables |

Bronze rows scanned per merge stayed batch-sized (orders: 6, 6, 3 across two scans per run, while its Bronze history grew to 7 rows). All test executions landed in one `dt` partition, so the scan opened every file of that day (6, 9, 12). Iceberg truncates the `raw_object_key` bounds to 16 characters, so the key filter prunes rows, not files, within a day. A daily run therefore reads the files of the days it promotes, not the whole table.

Integration test `tests/integration/lakehouse/test_silver_incremental_merge.py` runs Spark on copy-on-write and merge-on-read tables. Merge equals replace over ten key cases, and a re-run changes nothing. A positive control with an `updated_at`-only guard differed on 3 rows. Unit tests: `tests/unit/lakehouse/test_silver_incremental.py` (SQL, plan, registry, refresh flow, batch check), `test_merge.py`, `test_write_mode.py`, `test_silver.py`.

## Amendment 2026-12-10: Gold refresh per source (ODP-147)

Points 5 and 7 change. With BioGuardia in the lakehouse, one Gold flag meant that a refresh of any source rebuilt every Gold model.

- **Pending state.** Completing a Silver dataset marks `(gold, source_id, dataset)` in `pending_layers`, in the transaction that clears its Silver flag. The single `(gold, dbt, gold)` row is no longer written. A stack that still has it pending builds every model once and clears it.
- **Selection.** `dbt-build` reads every Gold mark, then runs `dbt build --select source:silver.<table>+ …` for the pending datasets, which builds each model downstream of them and its tests. Reconciliation and dbt unit tests stay excluded. A model with no pending input gets no new Iceberg snapshot. A `fct_*_quality_findings` model must descend from every Silver dataset whose quarantine findings it reads, or a refresh of that dataset alone leaves its findings stale. Six models do through their facts. `fct_geography_quality_findings` reads `ibge_localidades.municipios` findings with no IBGE parent, so it carries a `-- depends_on:` edge to that source. A unit test checks the rule for every findings model. A model that reads several sources is rebuilt when any of them is pending. `--full-rebuild` builds every model.
- **Models with no Silver parent.** `gold_shared` models (`dim_date`) carry the tag `gold_static`. `dbt-build` adds `tag:gold_static` only while `gold_shared` has no table (one Trino `information_schema` count) or on `--full-rebuild`, so a fresh stack builds them and a normal refresh leaves them alone.
- **Completion.** After a build that exits 0 and the artifact publish, each mark read before the build is cleared if it was not re-marked meanwhile. A failed build clears none. A pending dataset that no dbt source declares (BioGuardia until ODP-103) builds nothing and its mark clears; the step names it. The dbt source names are read from `dbt/models/sources.yml`; an unreadable file fails the step instead of clearing marks.
- **Unchanged.** `stage-quarantine` still runs while any Gold mark is pending and rewrites `gold_staging.quarantine_findings` from every source; the P3-16 gate still blocks Gold on any open Bronze or Silver check.

Evidence, 2026-12-10, on a worktree stack seeded with every batch source (Olist from staged CSVs, IBGE, DummyJSON, demo_storefront, olist_synth_cdc), `scripts/odp_147_gold_selection_check.sh`:

| Run | `dbt build` | Gold tables with a new version |
| --- | --- | --- |
| Bootstrap on empty Gold (every dataset pending) | 18 sources plus `tag:gold_static`, 294 nodes passed, 96 s | all 55 created, `dim_date` included |
| `olist_synth_cdc` re-extract | 4 sources, 62 nodes, 11 s | 13 of 13 `olist_synth_operations`; 0 of the other 42 |
| `demo_storefront` new batch | 1 source, 39 nodes, 9 s | 7 of 7 `storefront_behavior`; 0 of the other 48 |
| `ibge_localidades` re-extract | 1 source, 175 nodes, 29 s | 34, exactly the models `dbt ls` selects downstream of IBGE in five schemas, `fct_geography_quality_findings` included; 0 of the other 21 |
| `olist_synth_cdc` re-extract, dbt exits 1 | step failed | none; the 4 marks stayed pending. The retry (62 nodes, 9 s): 13 of 13 `olist_synth_operations`, marks cleared |
| Nothing new | skipped | no Iceberg table changed |
| `dbt-build --full-rebuild` | every model, 294 nodes, 31 s | all 55 |

Unit tests: `tests/unit/lakehouse/test_gold_selection.py` (selector, command vector, dbt source name parity, `gold_static`, legacy row, failed build, a mark written during the build, unread datasets, Trino error), `test_refresh.py`, `test_dbt_artifacts.py`, `test_silver_incremental.py`.

## Notes

Code: `lakehouse/promotion_registry.py`, `lakehouse/bronze.py`, `lakehouse/refresh.py`, `lakehouse/medallion_build.py`, `lakehouse/silver/incremental.py`, `lakehouse/silver/common.py`, `lakehouse/merge.py`, `lakehouse/reconciliation.py`, `airflow/dags/ingest_common.py`, `airflow/dags/transform_lakehouse.py`.
