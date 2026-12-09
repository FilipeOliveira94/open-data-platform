# Raw storage layout and ingestion metadata

Conventions for Phase 1 auditable landing in object storage. Decision record: [ADR-0020](../decisions/0020-raw-storage-layout.md).

## Raw vs local staging vs Bronze

| Location | Role | When |
| --- | --- | --- |
| Object store `raw/…` | Auditable lakehouse landing (source of truth for ingested bytes) | Every batch writer (P1-04+) |
| Local `data/raw/` | Gitignored fetch/staging (e.g. Kaggle unzip) | Before upload; never committed (ADR-0018) |
| Bronze tables | Near-source **tabular** layer + metadata columns | [Bronze layer](bronze-layer.md) (P2-03) |

## Bucket and configuration

| Setting | Purpose | Example |
| --- | --- | --- |
| `ODP_RAW_BUCKET` | Bucket for auditable raw objects | `odp-raw` |
| MinIO endpoint / creds | Same as Phase 0 (`MINIO_*`) | See `.env.example` |

MinIO serves this layout over the S3 API; only the endpoint and credentials are configuration.

## Object key layout

```text
raw/{source_id}/{dataset}/dt={YYYY-MM-DD}/execution_id={execution_id}/{object_name}
```

| Segment | Meaning |
| --- | --- |
| `raw` | Fixed layer prefix (not Bronze/Silver/Gold) |
| `source_id` | Stable source identifier (snake_case) |
| `dataset` | Dataset or entity within the source (snake_case) |
| `dt=` | UTC calendar date of the run (`ingestion_ts` date), or the business date the writer passes as `partition_date` (BioGuardia: the export date) |
| `execution_id` | Single pipeline/run identifier (UUID or orchestrator run id) |
| `object_name` | File name within the run (e.g. `orders.csv`, `products.json`) |

### Examples

| Source | Example key |
| --- | --- |
| Olist e-commerce | `raw/olist_brazilian_ecommerce/orders/dt=2026-10-18/execution_id=run-001/olist_orders_dataset.csv` |
| Olist marketing funnel | `raw/olist_marketing_funnel/qualified_leads/dt=2026-10-18/execution_id=run-001/olist_marketing_qualified_leads_dataset.csv` |
| DummyJSON products | `raw/dummyjson_products/products/dt=2026-10-18/execution_id=run-001/products-skip-000000.json` |
| PostgreSQL extract | `raw/olist_synth_cdc/orders/dt=2026-10-18/execution_id=run-001/orders_2026-10-17_2026-10-18.json` |
| IBGE Localidades | `raw/ibge_localidades/municipios/dt=2026-10-18/execution_id=run-001/municipios.json` |
| Demo storefront clickstream | `raw/demo_storefront/clickstream/dt=2026-10-18/execution_id=run-001/events.jsonl` |
| BioGuardia export table | `raw/bioguardia_ops/incidents/dt=2026-11-26/execution_id=2026-11-26-v1/incidents.csv.gz` |
| BioGuardia export manifest | `raw/bioguardia_ops/export_manifest/dt=2026-11-26/execution_id=2026-11-26-v1/manifest.json` |

### BioGuardia drops (ODP-94)

A BioGuardia drop lands differently from the other sources, by decision of Filipe on 2026-12-09:

- `dt=` is the **export date** and `execution_id` is `<export date>-v<export version>`. The same drop always writes the same keys, so a re-run on another day overwrites instead of adding a second complete copy. The ingestion time stays in `_ingestion_ts`.
- Each table file lands **byte for byte**, still gzip (`compression: gzip` in its contract), so its SHA-256 equals the drop manifest's. Bronze (ODP-95) reads it with Spark directly from `s3a://` ([BioGuardia Bronze](airflow-local.md#bioguardia-bronze-odp-95)).
- The drop's `_manifest.json` lands unchanged as `manifest.json` in the sibling dataset `export_manifest`, with the same `dt` and `execution_id`. Its `_COMPLETE` is written **after** every table's marker: a drop counts as landed only when that marker exists. Reconciliation R1 (ODP-101) reads the row counts and control totals from it.
- A version 2 is a new execution beside version 1, which stays for audit. The highest landed version of a `dt` supersedes the lower ones. Bronze keeps each version as its own `(dt, execution_id)` partition (ODP-95); Silver applies the rule (ODP-149).
- Nothing lands unless every file of the drop passed its SHA-256, byte and row-count checks ([Local Airflow](airflow-local.md#bioguardia-landing-odp-94)).

`source_id` / `dataset` values above are the writer conventions. Field lists, null rules, and classification live in [`config/contracts/`](../../config/contracts/) ([data contracts](data-contracts.md)).

## Ingestion metadata

Required on every raw write (S3/MinIO user-metadata and package helpers):

| Field | Type | Meaning |
| --- | --- | --- |
| `source_id` | string | Same as path segment |
| `execution_id` | string | Same as path segment |
| `_ingestion_ts` | string (UTC ISO-8601) | Processing/write time when the object was landed |

Time vocabulary (for later transforms; raw records write time as `_ingestion_ts`):

| Concept | In raw layer |
| --- | --- |
| Ingestion / processing time | `_ingestion_ts` (required) |
| Event time | Source-specific; not required on the object envelope |
| Business / watermark window | Encoded in `object_name` or future sidecar; not a mandatory path segment in P1-02 |

## Idempotency

- Same `(source_id, dataset, dt, execution_id, object_name)` → same object key.
- A re-run with the same execution identity **overwrites** the object (last write wins).
- Changing `execution_id` creates a new key (new run), which is intentional for audit of distinct executions.
- The raw object keeps every row. A repeated primary key is reported, not reduced to one survivor ([Silver](silver-layer.md)).
- Invalid rows are copied to a sidecar in the same bucket. The key is `quarantine/{source_id}/{dataset}/dt={YYYY-MM-DD}/execution_id={execution_id}/{object_name}.jsonl`. A clean rerun of that identity deletes the sidecar. Reprocessing it is P3-07.

## Package API

| Module | Responsibility |
| --- | --- |
| `open_data_platform.ingestion.paths` | Build and validate raw and quarantine object keys |
| `open_data_platform.ingestion.metadata` | Typed metadata → object user-metadata map |
| `open_data_platform.ingestion.writer` | Put bytes to `ODP_RAW_BUCKET` under `raw/` or `quarantine/`, with key + metadata |
| `open_data_platform.ingestion.quarantine` | Classify before any put. The sidecar put calls `write_raw_object`. A clean rerun deletes the sidecar |
| `open_data_platform.contracts.records` | Classify nulls, types, and duplicate primary keys. No storage I/O |
| `open_data_platform.ingestion.http` | GET with the caller's retry, redirect, and response-size policy |
| `open_data_platform.ingestion.kaggle_download` | Download one Kaggle dataset zip and extract an expected file set |
| `open_data_platform.ingestion.olist` | Fetch the Olist snapshots and write each CSV through the raw writer |
| `open_data_platform.ingestion.dummyjson_products` | Fetch DummyJSON `/products` pages and write each page through the raw writer |
| `open_data_platform.ingestion.olist_synth_cdc` | Extract a half-open `updated_at` window from schema `olist_synth` and write one JSON array per dataset |
| `open_data_platform.ingestion.demo_storefront` | Generate a fictional storefront clickstream and write one JSONL object |
| `open_data_platform.ingestion.ibge_localidades` | Fetch the IBGE municipality list and write one JSON array through the raw writer |

Olist historical ingestion, the DummyJSON products client, the PostgreSQL windowed extract, the demo storefront generator, and the IBGE localidades client call these helpers. DummyJSON products and IBGE localidades call `ingestion.http`.

## Out of scope (this document)

- Data contract field lists — [`data-contracts.md`](data-contracts.md) (this document keeps path and object metadata only)
- Bronze tables — [bronze layer](bronze-layer.md) (P2-03)
- Quarantine reprocess path — P3-07
