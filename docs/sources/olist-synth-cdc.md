# olist-synth-cdc

| Field | Value |
| --- | --- |
| Name | olist-synth-cdc |
| Type | Database (seed + CDC) |
| Role | Windowed batch extract and CDC change stream in the Olist domain |
| URL | Local Compose service (`docker-compose.yml`; not a public dataset URL) |
| Gold Domain | `olist_synth_operations` |
| License | Seed from Olist under CC BY-NC-SA 4.0 constraints, or synthetic Olist-like rows in CI |
| Access | App connection via env placeholders; seed from local `data/raw/…` or synthetics |
| Decision | ADR-0007 / ADR-0008 (patterns); seed notes with D-019 sources |
| Related Issue | P1-06 (extract); Phase 4 (CDC) |

Renamed in R1-03 (2026-11-27): formerly `postgres_oltp`, with PostgreSQL schema `oltp` and Gold schema `oltp_operations`. The name says what the source is: synthetic rows in the Olist shape, served by the local PostgreSQL and captured with CDC from Phase 4. Dated records (status log, reviews, live-run docs, ADRs) keep the old names.

Minimal v1 is locked in [`config/contracts/olist_synth_cdc/`](../../config/contracts/olist_synth_cdc/): `sellers`, `customers`, `orders`, `order_items`. Each table has an explicit primary key and a non-null `updated_at` watermark for windowed extract. Other columns follow the Olist dataset of the same grain. Vocabulary: [`docs/architecture/data-contracts.md`](../architecture/data-contracts.md).

## Schema and window

The tables live in schema `olist_synth` inside the Compose database (`POSTGRES_DB`, default `odp`). DDL: `src/open_data_platform/ingestion/olist_synth_cdc/schema.sql`. `updated_at` is `timestamptz`. Since P3-16 a `BEFORE UPDATE` trigger (`set_updated_at`) sets `updated_at` to `clock_timestamp()` when an `UPDATE` does not change it. The extract fails when a table lacks the trigger; `python -m open_data_platform.ingestion.olist_synth_cdc apply-schema` adds it without reseeding. The four tables of a window are read in one `REPEATABLE READ, READ ONLY` transaction, and a window is read only 15 minutes after its end ([Local Airflow](../architecture/airflow-local.md#watermark-settle-lag-and-snapshot-p3-16)).

The extract predicate is half-open:

```text
updated_at >= start AND updated_at < end
```

`start` and `end` are timezone-aware instants normalized to UTC, and both must fall on UTC midnight. A daily call passes a one-day window. A weekly call passes a seven-day window. Both calls use `extract_olist_synth_cdc`. Any other pair of UTC midnights uses that same function. The caller supplies both bounds. This module does not store a high-water mark.

Each dataset becomes one JSON array. The object name is `{dataset}_{start_date}_{end_date}.json`, using the UTC dates of the bounds. Example: `orders_2026-10-17_2026-10-18.json`. The `dt=` partition stays the ingestion date ([raw storage layout](../architecture/raw-storage-layout.md)). A window with no rows is stored as `[]`. The same `execution_id`, ingestion timestamp, and window overwrite that object. A structural mismatch fails the batch and leaves objects already written for that execution in place. A null or a value of the wrong JSON type stays in the array and is copied to the quarantine sidecar. A naive timestamp or a non-finite number fails before the write. The synthetic seed still rejects a duplicated fixture key before it loads.

Grain and keys stay on the v1 contracts.

## Commands

`seed` creates the schema when it is missing and replaces every row in the four `olist_synth` tables with `tests/fixtures/olist_synth_cdc/synthetic.json`. The fixture is synthetic. Olist files stay outside git. Re-running `seed` loads that fixture again.

```bash
uv run python -m open_data_platform.ingestion.olist_synth_cdc seed
```

```bash
uv run python -m open_data_platform.ingestion.olist_synth_cdc extract \
  --window-start 2026-10-17T00:00:00Z \
  --window-end 2026-10-18T00:00:00Z \
  --execution-id run-001 \
  --ingestion-ts 2026-10-25T12:00:00Z
```

Connection settings are `POSTGRES_HOST`, `POSTGRES_PORT`, and `POSTGRES_DB`. `seed`, `apply-schema` and `setup-roles` connect as `POSTGRES_USER`; `extract` connects as the read-only `ODP_SOURCE_READER_USER` with `ODP_SOURCE_READER_PASSWORD` and never falls back to the admin ([roles](../architecture/postgres-logical-replication.md#roles)). Run `make source-roles` once before the first extract on a new stack. The raw bucket is `ODP_RAW_BUCKET`. A weekly window is the same command with `--window-end` seven days after `--window-start`.

`seed_olist_synth_cdc` runs `seed`. `ingest_olist_synth_cdc` runs `extract` and passes the window bounds through. The seed DAG is not upstream of the extract. On 2026-11-12 `seed_olist_synth_cdc` run `manual__2026-11-12T17:12:21.152531+00:00` finished `success` and left sellers 5, customers 2, orders 2, and order items 2, with the fixture `updated_at` span. The extract run `manual__2026-11-12T17:07:21.830105+00:00` wrote customers 1, order items 1, orders 1, and sellers 2 for `2026-10-17` to `2026-10-18`, matching `COUNT(*)` on `olist_synth`. Schedules and catchup are P3-04 and P3-05. Detail: [Local Airflow](../architecture/airflow-local.md).

CDC is Phase 4. The Gold schema is `olist_synth_operations`, specified in [Gold model design](../architecture/gold-model-design.md). Those keys stay apart from the historical Olist facts. SCD Type 2 for these tables is P4-08.
