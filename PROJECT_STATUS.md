# Project status

Current state only; no history (that is in PRs, [`CHANGELOG.md`](CHANGELOG.md) and [`docs/history/`](docs/history/)). Updated by the PR that changes the state. Attributes: [`ROADMAP.md`](ROADMAP.md). Decisions: [`DECISIONS.md`](DECISIONS.md).

## Now

- **Open milestones:** [v0.4.0 BioGuardia telemetry in Gold](https://github.com/FilipeOliveira94/open-data-platform/milestone/3) (next). [v0.3.0 BioGuardia batch Gold](https://github.com/FilipeOliveira94/open-data-platform/milestone/2) is delivered with ODP-101's R3 PR ([`CHANGELOG.md`](CHANGELOG.md)) and waits for Filipe to close it.
- **Priority:** BioGuardia telemetry in Gold (Stage 2 of [`docs/BIOGUARDIA.md`](docs/BIOGUARDIA.md), v0.4.0): telemetry to Bronze ([ODP-98](https://github.com/FilipeOliveira94/open-data-platform/issues/98)) and Silver ([ODP-99](https://github.com/FilipeOliveira94/open-data-platform/issues/99)), SCD Type 2 dimensions ([ODP-96](https://github.com/FilipeOliveira94/open-data-platform/issues/96)), stream completeness R2 ([ODP-142](https://github.com/FilipeOliveira94/open-data-platform/issues/142)) and wildfire and watershed Gold ([ODP-102](https://github.com/FilipeOliveira94/open-data-platform/issues/102)). Stage 1 (batch Gold) is delivered.
- **Live:** the platform report site on GitHub Pages, https://filipeoliveira94.github.io/open-data-platform/, deployed from `main` by `pages.yml`; it reports v0.1.0 and the 2026-12-04 full rebuild (ODP-126). The platform itself runs only on the local Docker Compose stack ([ADR-0029](docs/decisions/0029-open-source-only-platform.md)).
- **Parked:** the CDC work after ODP-46 is unscheduled. Stop it with `make cdc-drop`; resume with `make cdc-up` and `make cdc-stream-rebuild` ([cdc-streaming](docs/epics/cdc-streaming.md)).
- **Local stack:** the main checkout's Compose stack (`open-data-platform` project) holds the full lakehouse rebuilt on 2026-12-04 at `074191b`, with Airflow up. A later thread that needs live data can use it from the main checkout (AGENTS.md §3, Shared resources).

## Health

| Area | State | Note |
| --- | --- | --- |
| CI | green | `ci.yml` and `pages.yml` passed on `main` at 7dab32c; heavy jobs skip on docs-only PRs (ODP-109) |
| Deploy | automatic | `pages.yml` deploys the site from `main`; nothing else deploys |
| PR text | green | `pr-text.yml` checks each PR's issue and epic links (#112) |

## Waiting on Filipe

- None. No open issue carries `needs:filipe`.

## Known limits

- The windowed batch extract does not see hard deletes; a deleted row stays in Silver and Gold. The CDC consumer (`make cdc-stream`, [ODP-46](https://github.com/FilipeOliveira94/open-data-platform/issues/46)) applies deletes to its own `stream.*` tables. No Gold mart reads them yet ([ODP-134](https://github.com/FilipeOliveira94/open-data-platform/issues/134)).
- A late commit (`updated_at` before a window closes, committed after the weekly run that covers it) is missed by the batch path; backfill or CDC picks it up.
- Silver and Gold are visible to readers before their checks run, and Gold models are replaced one at a time (review R6, [ODP-69](https://github.com/FilipeOliveira94/open-data-platform/issues/69)).
- Each Gold build publishes its dbt manifests to the `odp-dbt-artifacts` bucket ([ODP-139](https://github.com/FilipeOliveira94/open-data-platform/issues/139), [layout](docs/architecture/dbt-artifacts.md)); readers use the MinIO credentials of `.env`, as there is no read-only MinIO user yet.
- Each daily Bronze partition adds small files until compaction, and a pending `append_only` Silver dataset re-reads its whole Bronze table; `incremental_window` merges only the newly promoted objects (ODP-133) ([ODP-60](https://github.com/FilipeOliveira94/open-data-platform/issues/60)).
- `stage-quarantine` lists the whole `quarantine/` prefix (keys and ETags) but reads and merges only new, replaced or removed sidecars ([ODP-148](https://github.com/FilipeOliveira94/open-data-platform/issues/148)); a change to how findings are parsed needs `make live-rebuild`. 1,603 legacy `order_reviews` findings from `run-001` show `silver_action = flagged` with no Silver row.
- Spark `local[*]` runs inside the Airflow scheduler container and shares its CPU and memory. The `lakehouse_gold` pool is held per task, not per run, so a waiting `dbt_reconcile` can read a half-rebuilt lakehouse.
- `docker compose --profile orchestration stop` with no service names also stops PostgreSQL and MinIO; stop the three Airflow services by name. `make live-*` targets and the DAGs must not run at the same time.
- dbt unit tests need Trino and the built parents, so CI does not run them; `make dbt-unit` runs them locally.
- A contract type change takes effect on `make live-rebuild`; until then the Gold `column_types` tests can fail `dbt_build`.
- Olist data is CC BY-NC-SA 4.0: fetched locally, never committed ([ADR-0018](docs/decisions/0018-historical-dataset-redistribution.md)). Community MinIO is AGPLv3 ([ADR-0002](docs/decisions/0002-object-storage-minio-s3.md)).
- The CDC source (`POSTGRES_DB`) shares one PostgreSQL server with the Airflow metadata and the Iceberg catalog; they are separate databases, and the extract and Debezium use their own roles ([logical replication](docs/architecture/postgres-logical-replication.md)). An existing stack needs `docker compose up -d postgres` (for `wal_level=logical`) and `make source-roles` once.
- Debezium (`make cdc-up`, [Debezium CDC](docs/architecture/debezium-cdc.md)) writes the `olist_synth` changes, truncates included, to Kafka at least once. The event schema and the consumer rules are in [CDC event schema](docs/architecture/cdc-event-schema.md). The consumer ([CDC stream consumer](docs/architecture/cdc-stream-consumer.md)) is started by hand and runs one instance at a time. CDC topics keep 72 hours, so a consumer further behind stops and needs `make cdc-stream-rebuild` (a new snapshot). The stream tables keep soft-deleted keys and get no snapshot expiry or compaction yet. The change log keeps every event with its `pii` columns (synthetic), like Bronze, with no erasure path.
- End-to-end exactly-once is not claimed for any path.
- Deferred for all sources (2026-12-08): PII protection ([ODP-97](https://github.com/FilipeOliveira94/open-data-platform/issues/97)), snapshot expiry ([ODP-60](https://github.com/FilipeOliveira94/open-data-platform/issues/60)) and the footprint ([ODP-58](https://github.com/FilipeOliveira94/open-data-platform/issues/58)). BioGuardia Silver will hold synthetic direct identifiers and free text; only the Gold boundary test keeps them out of Gold. Without expiry, every Iceberg snapshot keeps its files, so disk grows with each refresh.
- BioGuardia drops reach Bronze and Silver ([BioGuardia drops](docs/architecture/silver-layer.md#bioguardia-drops-odp-149), ODP-149). Gold reads them in the BioGuardia biodiversity, operations and shared schemas, incrementally by changed week or day ([incremental Gold](docs/architecture/gold-layer.md#incremental-gold-by-changed-period-odp-103), ODP-103), and in full tables for restoration (planting survival, carbon stock) and incidents (lifecycle, enforcement outcomes) (ODP-157). Every drop is reconciled from its manifest through Bronze to Silver in `bioguardia_reconciliation` ([R1](docs/architecture/gold-layer.md#bioguardia-reconciliation-odp-101), ODP-101), and every fine is reconciled against its payments in exact BRL by class (R3, ODP-101), on the current Silver state. An incremental week keeps the zone a device had when it was built, until a full rebuild or ODP-96. Rows whose event time did not parse are findings, not mart rows ([ODP-158](https://github.com/FilipeOliveira94/open-data-platform/issues/158)). Bronze and Silver each run one Spark application per table, so a drop's refresh costs about 50 Spark start-ups. A change table's Silver `MERGE` reads the whole Silver table, which grows with distinct keys, and a version 2 of an append table re-reads that table's whole Bronze history.
- `lakehouse_state.storage_bytes` records stored and live bytes per Iceberg table after each `transform_lakehouse` run (ODP-95).
- Every Trino client authenticates with a password over HTTPS 8443 ([Trino access](docs/architecture/trino-access.md), [ADR-0030](docs/decisions/0030-trino-authentication.md), ODP-141); `make trino-auth` writes the secrets to `~/.config/odp/trino`. `governed-metrics-mcp` reads the `bioguardia_*` schemas only, through the read-only `iceberg_readonly` catalog. The certificate is self-signed, and whoever can read the `odp` client files can log in as `odp`.
