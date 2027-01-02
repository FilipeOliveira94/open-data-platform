# Architecture Decision Log

Short index of architecture choices for the Open Data Platform. **Rationale, alternatives, consequences and evidence live in ADRs** under [`docs/decisions/`](docs/decisions/).

| Decision log | Reference |
| --- | --- |
| Owns | Decision index and status |
| Detail | [`docs/decisions/`](docs/decisions/) (one ADR per decision) |
| Related | `PROJECT_STATUS.md`, `ROADMAP.md`, `docs/history/project-genesis.md` (previously `docs/project-context-for-cursor.md`), `AGENTS.md` |

**How to use:** skim the table for direction and implementation status; open the ADR for *why*. **Proposed** is the planned stack; **Implemented** is what is verified in the repository (update when evidence is recorded in the architecture doc or ADR and in `docs/history/status-log.md`; `PROJECT_STATUS.md` summarizes it).

## Lifecycle

| State | Meaning |
| --- | --- |
| `proposed` | Preferred for planning; not binding until approved |
| `approved` | Accepted (with PoC evidence when the roadmap requires it) |
| `superseded` | Replaced by a later ADR |
| `rejected` | Declined; kept for auditability |

**Rules:** prove stack compatibility before approving format/catalog/engine combos; never claim end-to-end exactly-once without a written proof; when status or implementation changes, update this index and the ADR together.

## Index

| ID | Topic | Proposed stack | Implemented stack | State | ADR |
| --- | --- | --- | --- | --- | --- |
| D-001 | Runtime | Docker Compose (local). The AWS IaC half is superseded by D-029 | Compose baseline: PostgreSQL 16 + MinIO (Phase 0) | `approved` | [ADR-0001](docs/decisions/0001-runtime-compose-local-aws-iac.md) |
| D-002 | Object storage | MinIO (local, AGPLv3), S3-compatible API | `coollabsio/minio:RELEASE.2025-10-15T17-29-55Z` (community rebuild; official images pulled for AIStor) | `approved` | [ADR-0002](docs/decisions/0002-object-storage-minio-s3.md) |
| D-003 | Table format | Parquet + Apache Iceberg | Parquet files, Iceberg `1.12.0`, `format-version` 2. Spark `3.5.8-java17` writes. Trino `trinodb/trino:484` reads | `approved` | [ADR-0003](docs/decisions/0003-table-format-parquet-iceberg.md) |
| D-004 | Table catalog / SQL | Iceberg JDBC on Compose PostgreSQL + Trino | JDBC catalog, database `iceberg`, schema V1, name `local`; Trino `trinodb/trino:484`; Spark `3.5.8-java17` writes | `approved` | [ADR-0004](docs/decisions/0004-table-catalog-and-sql-engines.md) |
| D-005 | Compute / transform | Apache Spark; dbt for Gold | Spark `3.5.8` for Bronze/Silver; dbt-trino `1.11.0` (dbt Core `1.12.6`) for Gold on Trino `484`. Both run only in the runtime image `odp-runtime:airflow3.4.0-spark3.5.8` (P3-03 addendum) | `approved` | [ADR-0005](docs/decisions/0005-compute-and-transform.md) |
| D-006 | Orchestration | Apache Airflow (OSS) locally | `odp-runtime:airflow3.4.0-spark3.5.8` built on `apache/airflow:3.4.0-python3.12` (same image runs Spark and dbt, P3-03), LocalExecutor, profile `orchestration`, metadata database `airflow`, task logs in MinIO `odp-airflow-logs` | `approved` | [ADR-0006](docs/decisions/0006-orchestration.md) |
| D-007 | Daily / weekly batch | Windowed PostgreSQL extract; Airflow daily and weekly schedules | DAGs `ingest_olist_synth_cdc_daily` (00:00 UTC, catchup, P3-04) and `ingest_olist_synth_cdc_weekly` (Monday, seven-day window, P3-05) | `approved` | [ADR-0007](docs/decisions/0007-daily-weekly-batch.md) |
| D-008 | Streaming CDC | PostgreSQL logical replication, Debezium, Kafka, Spark Structured Streaming | Logical replication on PostgreSQL 16 (ODP-43); Debezium Connect 3.7.1.Final on the shared Kafka 4.3.2 broker, profile `cdc` (ODP-44) | `proposed` | [ADR-0008](docs/decisions/0008-streaming-cdc.md) |
| D-009 | Observability | Prometheus + Grafana locally | `prom/prometheus:v3.13.7` and `grafana/grafana:13.4.1`, profile `monitoring` (ODP-55) | `approved` | [ADR-0009](docs/decisions/0009-observability.md) |
| D-010 | Lineage | OpenLineage where verified; dbt lineage | OpenLineage events from the BioGuardia landing and from every step between Bronze and Gold, as JSON in MinIO `odp-lineage` for 30 days, without a lineage server: `lineage.py`, `lakehouse/table_lineage.py`, `lakehouse/dbt_lineage.py`, OpenLineage `1.55.0` (ODP-235, ODP-241, ODP-57) | `approved` | [ADR-0010](docs/decisions/0010-lineage.md) |
| D-011 | IaC / CI | Superseded by D-029: no IaC tree; CI on GitHub Actions without cloud credentials | — | `superseded` | [ADR-0011](docs/decisions/0011-iac-and-ci-credentials.md) |
| D-012 | Medallion layers | Bronze / Silver / Gold. Source families `olist_analysis` and `product_analysis`. Gold schemas: marketplace operations, customer CRM, seller acquisition, Brazil geography, catalog, storefront, olist-synth operations | Bronze + Silver Iceberg namespaces; Gold Iceberg schemas via dbt-trino (55 tables, P2-06) | `approved` | [ADR-0012](docs/decisions/0012-medallion-layers.md) |
| D-013 | Data contracts | Contracts under `config/contracts/`; explicit quarantine/fail (no silent drops) | YAML contracts, structural loader (P1-03), and quarantine sidecar through the shared object writer (P1-10) | `approved` | [ADR-0013](docs/decisions/0013-data-contracts.md) |
| D-014 | Batch vs streaming | Daily batch, weekly batch, and CDC coexist; CDC does not replace batch | — | `proposed` | [ADR-0014](docs/decisions/0014-batch-vs-streaming-coexistence.md) |
| D-015 | Monorepo boundaries | Package owns business logic; thin DAGs and Compose configuration | — | `proposed` | [ADR-0015](docs/decisions/0015-monorepo-package-boundaries.md) |
| D-016 | Discovery / metadata | Deferred; evaluate DataHub / Amundsen / OpenMetadata later | — | `proposed` | [ADR-0016](docs/decisions/0016-data-discovery.md) |
| D-017 | Dataviz | JupyterLab + Superset, read-only via Trino. Approval waits on the P8-01 PoC | — | `proposed` | [ADR-0017](docs/decisions/0017-dataviz.md) |
| D-018 | Historical Olist datasets | CC BY-NC-SA 4.0 e-commerce + marketing funnel; no vendor; fetch-from-source | Provenance under `docs/sources/`; no dataset binaries in git (P1-01) | `approved` | [ADR-0018](docs/decisions/0018-historical-dataset-redistribution.md) |
| D-019 | HTTP API sources | P1-05 DummyJSON `/products`; IBGE Localidades (P1-08). BrasilAPI CEP withdrawn | DummyJSON products client; IBGE `municipios` client. No CEP dataset | `approved` | [ADR-0019](docs/decisions/0019-public-api-ingestion-source.md) |
| D-020 | Raw storage layout | Object-store `raw/{source_id}/{dataset}/dt=…/execution_id=…/`; metadata `source_id`, `execution_id`, `_ingestion_ts`; `data/raw/` is local staging only | Package helpers + unit tests (P1-02) | `approved` | [ADR-0020](docs/decisions/0020-raw-storage-layout.md) |
| D-021 | BrasilAPI CEP | Not a platform source. Geography is Olist geolocation plus IBGE, Gold schema `brazil_geography` | No CEP dataset (P1-09 withdrawn) | `approved` | [ADR-0021](docs/decisions/0021-withdraw-brasilapi-cep.md) |
| D-024 | Incremental lakehouse refresh | Promotion registry (raw key + ETag) in the catalog PostgreSQL; Bronze `MERGE` append of new complete objects; Silver rebuilds pending datasets, and `incremental_window` merges its new objects with a guarded `MERGE` (ODP-133 amendment); Gold while pending; Asset-scheduled transform; `--full-rebuild` for recovery | `lakehouse_state` schema, `lakehouse/refresh.py`, raw Assets on every ingestion DAG with batched events (P3-13) | `approved` | [ADR-0024](docs/decisions/0024-incremental-lakehouse-refresh.md) |
| D-025 | Extract window coverage ledger | `ingestion_state.extract_coverage` in the catalog PostgreSQL, one row per dataset per successful extract, `frequency` checked against the window length; gap report per frequency | `ingestion/coverage.py`, `make coverage-report`, PostgreSQL execution id `<dag_id>__<run_id>` (P3-06) | `approved` | [ADR-0025](docs/decisions/0025-extract-window-coverage-ledger.md) |
| D-026 | Bronze `dt` partitions and lakehouse run metadata | Bronze `PARTITIONED BY (dt)`; incremental `MERGE` limited to the staged `dt` partitions; `step_runs`, `dataset_runs`, `table_io` in `lakehouse_state` with scan and commit counts measured from the Spark event log and Iceberg commit reports; export-drop sources partitioned by `(dt, execution_id)` with one `INSERT OVERWRITE` per execution (ODP-95 amendment) | `lakehouse/run_log.py`, `lakehouse/spark_metrics.py`, `lakehouse/bronze_drops.py`, `make live-rebuild` migration (P3-08) | `approved` | [ADR-0026](docs/decisions/0026-bronze-partitions-and-run-metadata.md) |
| D-027 | BioGuardia Atlantic synthetic sources | Daily ops and finance file drops in `odp-landing` (manifest, `_SUCCESS`, versioned re-delivery) and a telemetry stream from one deterministic world model; synthetic PII that cannot be real; planted defects listed in `odp-evaluation`; Compose services outside Airflow | Package `open_data_platform.simulators.bioguardia`; Compose services `bioguardia-ops-export` (profile `sources`) and `bioguardia-telemetry` (profile `streaming`), image `odp-sources` (P11-02, P11-03) | `approved` | [ADR-0027](docs/decisions/0027-bioguardia-synthetic-sources.md) |
| D-028 | Telemetry message broker | Apache Kafka `4.3.2`, KRaft, one node, 72-hour retention, profile `streaming`; `confluent-kafka` 2.16.1 producer; shared with the Phase 4 CDC path (ADR-0008 addendum) | `apache/kafka:4.3.2` KRaft one node, topics from `kafka-init`, 72-hour retention; `confluent-kafka` 2.16.1 (P11-03) | `approved` | [ADR-0028](docs/decisions/0028-telemetry-message-broker.md) |
| D-029 | Open-source-only platform | Local Compose stack only; no cloud deployment path; Phase 7 and P6-03 withdrawn; FinOps becomes the measured local resource footprint and cost to run (P5-05); S3 API kept for MinIO | No IaC tree; CI on GitHub Actions without cloud credentials (R1-01) | `approved` | [ADR-0029](docs/decisions/0029-open-source-only-platform.md) |
| D-030 | Trino authentication | Every Trino client authenticates with a password over HTTPS; file-based access control; `governed-metrics-mcp` reads `bioguardia_*` schemas only, through a read-only Iceberg catalog; secrets outside the repo | HTTPS 8443 with a PBKDF2 password file, `docker/trino/rules.json`, catalog `iceberg_readonly`, `make trino-auth` and `trino-auth-init` (ODP-141) | `approved` | [ADR-0030](docs/decisions/0030-trino-authentication.md) |

`—` means not yet implemented or not yet verified in the repository. D-022 and D-023 are reserved for the table contract engine ([ODP-81](https://github.com/FilipeOliveira94/open-data-platform/issues/81)) and the BCB SGS source ([ODP-82](https://github.com/FilipeOliveira94/open-data-platform/issues/82)); their ADRs are written by those issues.

## Recording a new decision

1. Copy [`docs/decisions/_template.md`](docs/decisions/_template.md) to `docs/decisions/NNNN-short-slug.md`.
2. Fill context, decision, alternatives, consequences, evidence, revisit triggers.
3. Add one row to the index above (proposed stack, implemented stack, state, ADR link).
4. In `PROJECT_STATUS.md` → **Decisions (active)**, list only decisions that **gate the current phase** or were **approved in this phase**. Do not copy this full index.
5. When the choice is built and verified, set **Implemented stack** to the concrete versions/services (not a copy of Proposed until evidence exists).

## Changelog

| Date | Change |
| --- | --- |
| 2027-01-02 | D-009 approved (ODP-55): Prometheus and Grafana run as the Compose profile `monitoring`, verified live. The footprint measurement it names stays deferred (ODP-58) |
| 2026-12-09 | D-024 amendment (ODP-133): an `incremental_window` Silver dataset merges the Bronze objects it has not applied, with a guarded `MERGE` on the rebuild's full survivor order; `silver_applied_objects` records what each write applied; a merge run's Silver check compares with the last checked snapshot. Merge equalled a replace on the same Bronze, live and in the Spark integration test. Evidence in [ADR-0024](docs/decisions/0024-incremental-lakehouse-refresh.md#amendment-2026-12-09-incremental-merge-odp-133) |
| 2026-12-08 | D-027 addendum (Filipe, `docs/BIOGUARDIA.md`): PII protection (ODP-97), snapshot expiry (ODP-60) and the footprint (ODP-58) are deferred for all sources and no longer block BioGuardia Gold. BioGuardia Silver keeps the synthetic identifiers until ODP-97; Gold holds aggregates only, behind a tested Gold boundary ([ADR-0027](docs/decisions/0027-bioguardia-synthetic-sources.md#addendum-2026-12-08-pii-protection-deferred)) |
| 2026-11-27 | D-029 approved (R1-01, owner decision): the platform is open source only. Phase 7 and P6-03 withdrawn, D-011 superseded, D-001 keeps its Compose half, and the AWS counterparts leave D-002, D-004, D-006, D-009 and D-017 |
| 2026-11-27 | D-027 and D-028 approved: P11-02 and P11-03 verified (daily drops generated to 2026-12-31 within the 2 GB cap; the stream measured at about 1.02M events per hour across 00:00 UTC) |
| 2026-11-26 | D-027 and D-028 proposed (P11-01). Waiver approved by Filipe: P11-01 to P11-03 start before Phase 3 closes because they change no platform table, DAG, or contract; P11-04 onward wait for Phase 3 verified. ADR-0008 addendum: the Kafka broker arrives with P11-03 and ADR-0028 governs it |
| 2026-11-20 | D-024 approved: incremental lakehouse refresh (P3-13). Promotion registry and pending-layer flags in the catalog PostgreSQL (`lakehouse_state`), Bronze `MERGE` append of new complete raw objects, Silver rebuild of pending datasets, Gold while pending, `--full-rebuild` for recovery, and `transform_lakehouse` scheduled on raw Assets with batched events. Evidence in [`docs/architecture/bronze-layer.md`](docs/architecture/bronze-layer.md#result-2026-11-20-incremental-refresh-p3-13) |
| 2026-11-13 | D-005 addendum approved: one runtime image runs Airflow, Spark `3.5.8`, and dbt. The `spark:3.5.8-java17` service image and host dbt are gone. Approved after `transform_lakehouse` and `reconcile_gold` ran on it. D-006 implemented stack now names that image. Evidence in [`docs/architecture/airflow-local.md`](docs/architecture/airflow-local.md) |
| 2026-11-12 | D-006 approved: Airflow 3.4.0 LocalExecutor on the Compose `orchestration` profile. Task logs in MinIO. Celery and Flower are not a follow-up. Evidence in [`docs/architecture/airflow-local.md`](docs/architecture/airflow-local.md) |
| 2026-11-11 | D-017 selects JupyterLab + Superset for Phase 8. State stays `proposed` until the P8-01 Trino 484 PoC. QuickSight stays the AWS counterpart |
| 2026-11-06 | D-005 and D-012 approved: Spark remains Bronze/Silver; dbt-trino builds Gold (P2-06). Evidence in [`docs/architecture/gold-layer.md`](docs/architecture/gold-layer.md) |
| 2026-10-29 | D-003 approved: Parquet + Iceberg 1.12.0, format version 2, after Spark and Trino both used that table. D-004 approved: Iceberg JDBC catalog on PostgreSQL database `iceberg` plus Trino 484. Glue and Athena stay the AWS counterparts (Phase 7) |
| 2026-10-26 | D-013 approved. Invalid-record classification and the `quarantine/` sidecar are in the repository. The sidecar put goes through `write_raw_object` |
| 2026-10-25 | D-021 approved: BrasilAPI CEP withdrawn as obsolete. D-019 CEP clause superseded; DummyJSON and IBGE stay |
| 2026-10-18 | D-013: P1-03 landed YAML contracts and a structural loader; state stays `proposed` until approval |
| 2026-10-18 | D-020 approved: raw object-store layout + ingestion metadata conventions (P1-02) |
| 2026-10-17 | D-019 approved: DummyJSON (P1-05), IBGE Localidades planned, BrasilAPI CEP optional; D-012 Gold domains `olist_analysis` / `product_analysis` |
| 2026-10-17 | Recording rule: mirror only active/current-phase decisions into `PROJECT_STATUS.md` (full index stays here) |
| 2026-10-17 | D-018: approved — Olist Brazilian e-commerce + marketing funnel (CC BY-NC-SA 4.0); do not vendor; fetch-from-source (P1-01) |
| 2026-10-16 | D-002: noted MinIO official images removed for AIStor; community AGPLv3 builds remain OK for local use; Compose runtime verified |
| 2026-10-16 | P0-13: approved D-001 and D-002; recorded Compose baseline and MinIO community image pin |
| 2026-10-15 | Restructured to D-001–D-017: removed phase-0/K8s/placeholder ADRs; split compute vs orchestration and observability vs lineage; added medallion, contracts, coexistence, monorepo, discovery, dataviz |
| 2026-10-15 | Index columns: Proposed stack vs Implemented stack |
| 2026-10-15 | Initial decision log (P0-07) |
