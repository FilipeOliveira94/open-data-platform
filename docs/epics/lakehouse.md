# Lakehouse table writes

Epic issue: [ODP-116](https://github.com/FilipeOliveira94/open-data-platform/issues/116) · Slug: `lakehouse`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

Bronze, Silver and Gold tables are written and refreshed so that a reader never sees a partial or unaudited table.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body.
- One Iceberg commit replaces a table that readers use (P3-11). The refresh is incremental and reads new raw objects only ([ADR-0024](../decisions/0024-incremental-lakehouse-refresh.md)); Bronze is partitioned by `dt` ([ADR-0026](../decisions/0026-bronze-partitions-and-run-metadata.md)).
- Every pipeline issue answers the [pipeline design checklist](../pipeline-design-checklist.md) in its plan and acceptance.
- 2026-12-02: write-audit-publish (from the 2026-11-21 review) stays its own epic instead of joining `data-quality` (Filipe: an epic never mixes two clearly distinct objectives).
- 2026-12-09 (ODP-133): an `incremental_window` Silver dataset merges the Bronze objects promoted since its last Silver run, by primary key, with a guard on the rebuild's full survivor order (`updated_at`, `_ingestion_ts`, `execution_id`, `raw_object_key`, `record_index`), so a merge equals a replace and a re-run changes nothing. `silver_applied_objects` records each applied raw key and ETag. A bootstrap, `--full-rebuild`, or a changed or missing applied object replaces the table instead. Silver stays unpartitioned: event-day partitioning and dynamic partition overwrite go to the BioGuardia Silver issue (ODP-149), which reuses the batch, the guard and the per-policy `table_properties`. The `APPEND_ONLY` placeholder was removed ([ADR-0024](../decisions/0024-incremental-lakehouse-refresh.md#amendment-2026-12-09-incremental-merge-odp-133)).
- 2026-12-10 (ODP-147): Gold is pending per Silver dataset, and `dbt-build` selects `source:silver.<table>+` for the pending datasets, so a refresh of one source leaves the other sources' Gold tables at their snapshot. `gold_shared` models (no Silver parent) build on `--full-rebuild` and while `gold_shared` has no table (Filipe chose this over building them on every run). The P3-16 gate and `stage-quarantine` are unchanged ([ADR-0024](../decisions/0024-incremental-lakehouse-refresh.md#amendment-2026-12-10-gold-refresh-per-source-odp-147)).
- 2026-12-26 (ODP-221, Filipe): a task stopped from Airflow stops its step, and the pooled tasks share a file lock, because Airflow frees the pool slot of a stopped task before its step has ended ([how it works](../architecture/airflow-local.md#stopping-a-task-odp-221)). Cancelling what a stopped dbt step left in Trino was split off as ODP-223.
- 2026-12-27 (ODP-221, from its code review): a guard process beside each step finishes the stop and holds the lock when Airflow kills the task process first.
- 2026-12-27 (ODP-223, Filipe): a `lakehouse_gold` step that is stopped or fails by itself has its own statements in Trino cancelled. When the task process is killed, the next step cancels before it starts, not the guard, so the warning is in a task log. When Trino does not confirm the end, the next step goes on with a warning instead of failing: Bronze and Silver write without Trino, and failing would stop them while it is down.

### Target update patterns

The platform keeps three distinct ways to refresh data from the transactional PostgreSQL source:

| Use case | Pattern | What "done" means |
| --- | --- | --- |
| Daily batch | Scheduled incremental extract, then the lakehouse refresh | Idempotent daily window; a missed window is caught up or reported as a gap; the refresh reads the new data, not the whole history (verified, P3-04) |
| Weekly batch | Trailing seven-day re-extract on a weekly cadence | Re-reads the last seven daily windows and lands rows the daily run missed (verified, P3-05) |
| Streaming | Continuous CDC | Inserts, updates and deletes with explicit delivery semantics (`cdc-streaming`) |

### Source refresh matrix

Decided and verified in P3-12 (2026-11-20), except the rows marked as a later issue. Pattern semantics: [`data-contracts.md`](../architecture/data-contracts.md#update-patterns-p3-12). Every ingestion DAG emits its raw Asset on success, and `transform_lakehouse` is scheduled on those Assets.

| Source | Datasets | `update_pattern` | Cadence, trigger, DAG | A new run of the same data | Deletes | Time fields |
| --- | --- | --- | --- | --- | --- | --- |
| `olist_brazilian_ecommerce`, `olist_marketing_funnel` | 9 + 2 CSV | `snapshot` | Manual only (`ingest_olist`, no schedule): a fixed historical release | Silver reads the latest complete execution; same rows and counts | None (static) | Order and review dates are event time |
| `dummyjson_products` | `products` | `full_refresh` | Weekly, Monday 03:00 UTC (`ingest_dummyjson_products`), `catchup=False`: no window, the next full fetch covers a missed week | Latest complete execution replaces the previous one in Silver; a partial page set is ignored | Absent product leaves Silver | Ingestion time only |
| `ibge_localidades` | `municipios` | `full_refresh` | Monthly, day 1 at 03:00 UTC (`ingest_ibge_localidades`), `catchup=False`: no window, the next full fetch covers a missed month | Latest complete execution replaces the previous one in Silver | Absent municipality leaves Silver | Ingestion time only |
| `demo_storefront` | `clickstream` | `append_only` (contract v3; was `snapshot`) | Manual only (`ingest_demo_storefront`, no schedule): a demo generator | Every complete batch appends; a repeated `event_id` keeps the first ingested row | None (immutable events) | `event_time` is event time; a late event keeps it and Gold groups by it |
| `olist_synth_cdc` | 4 tables | `incremental_window` | Daily 00:00 UTC with catchup (`ingest_olist_synth_cdc_daily`, P3-04); weekly re-extract on Monday (`ingest_olist_synth_cdc_weekly`, P3-05); `ingest_olist_synth_cdc` stays manual | Window union; latest `updated_at` per key | Hard deletes invisible on batch; the CDC path (`cdc-streaming`) handles them | `updated_at` watermark; order dates are event time |
| `bcb_sgs` (Phase 10) | Series 1 and 11 | `incremental_window` by date | Daily on business days (P10-04, not built) | Window union per `(codigo_serie, data)` | Revisions overwrite by key | `data` is the business date |
| `bioguardia_ops` (Phase 11) | 22 tables | `snapshot` (6 master tables), `incremental_window` on `updated_at` (7 change tables), `append_only` (9) | Daily drop released 02:00 BRT; ingestion DAG with catchup (P11-05, not built) | Version 2 of a date supersedes version 1 | Absence from a snapshot; `deleted_records` for change tables | `-03:00` local times; the export date is the local business day |
| `bioguardia_finance` (Phase 11) | `fine_payments` | `append_only` | Daily drop released 06:00 BRT (P11-05, not built) | Same as `bioguardia_ops` | None | `posted_on` decides the drop; `paid_on` is the business date |
| `bioguardia_telemetry` (Phase 11) | 4 Kafka topics | `append_only` events, dedupe on `event_id` | Continuous streaming service (P11-09, not built) | A replay duplicates events after the checkpoint | None (immutable events) | `event_time` is the device clock; `gateway_time` is arrival |

---

## Reports

- Phase 2 and Phase 3 live runs: [`phase-2-live-run.md`](../architecture/phase-2-live-run.md), [`phase-3-live-run.md`](../architecture/phase-3-live-run.md). Index: [`phase-3-orchestration.md`](../architecture/phase-3-orchestration.md).

## User feedback

None recorded yet.

## Contributing factors

- Readers are Trino, dbt and the checks of `data-quality`; the write-audit-publish gate is shared with those checks.

## Limitations

- A statement of a stopped dbt step can still write its table for up to 5 minutes in three cases that Filipe accepted on 2026-12-27 (ODP-223): Trino does not confirm its end; the task process is killed and no `lakehouse_gold` step follows; the scheduler container is recreated ([limit](../architecture/airflow-local.md#stopping-a-task-odp-221)).
- Silver and Gold tables are visible to readers before their checks run, until write-audit-publish lands.
- Silver and Gold have no Iceberg partition spec; file size is the engine default ([`phase-2-lakehouse.md`](../architecture/phase-2-lakehouse.md)). A per-table spec is a new design and waits for an issue that needs it.
- A Silver merge prunes Bronze to the `dt` partitions of its batch; within a day it opens every file, because Iceberg truncates the `raw_object_key` bounds to 16 characters, and keeps only the batch rows. The `MERGE` still scans the Silver target to join on the key; copy-on-write rewrites each data file a matched key lives in (ODP-133).
- The Silver check of a merge run checks the batch against a baseline snapshot: key count equals the baseline's keys plus the batch's new keys, every batch key is present, and no excluded batch row reached Silver. It does not recheck rows outside the batch; it falls back to the full check when no baseline exists or the baseline snapshot expired (ODP-133).

## Risks

- A write, merge, delete or backfill that silently loses or corrupts table data (`hi:table-data`).
