# ODP-126: full lakehouse rebuild and Gold results

One rebuild of every layer from empty Docker volumes, on 2026-12-04 from 21:08:31Z to 21:29:22Z (UTC), including the two stops described under Steps. It is the source of every number in the report site's Results section ([ODP-126](https://github.com/FilipeOliveira94/open-data-platform/issues/126)). Logs went to `.local/odp-126/` in the main checkout and hold counts, states and durations, never row values.

## Setup

| Item | Value |
| --- | --- |
| Commit | `main` at `074191b` (after ODP-43, #128) |
| Machine | AMD Ryzen 7 5800X (8 cores, 16 threads), 32 GB RAM, Ubuntu 26.04 LTS, Docker 29.10.1 |
| Compose memory caps | Trino 3 GB, Airflow scheduler 4 GB, PostgreSQL 1 GB, MinIO 768 MB (local `docker-compose.override.yml`, not committed) |
| Volumes | Empty at start: every volume of the project was removed before the run |
| Olist data | The Kaggle CSVs already staged in `data/raw/` (CC BY-NC-SA 4.0, never committed, [ADR-0018](../decisions/0018-historical-dataset-redistribution.md)) |

## Steps

The steps ran in this order with the `.env` of the checkout. Wall time is the time of the command's successful run.

| Step | Command | Result | Wall time |
| --- | --- | --- | --- |
| Runtime image | `make runtime-build` | Built | 31.0 s |
| PostgreSQL and MinIO | `make up` | Started | 0.0 s |
| Olist (2 Kaggle datasets) | `python -m open_data_platform.ingestion.olist --execution-id run-001` | Staged CSVs reused, written to raw | 8.9 s |
| DummyJSON | `python -m open_data_platform.ingestion.dummyjson_products --execution-id run-001` | Written | 5.0 s |
| IBGE | `python -m open_data_platform.ingestion.ibge_localidades --execution-id run-001` | Written | 0.6 s |
| Storefront clickstream | `python -m open_data_platform.ingestion.demo_storefront --execution-id run-001 --seed 7 --count 100 --event-time-start 2026-10-18T00:00:00Z` | Written | 0.3 s |
| olist-synth-cdc seed | `python -m open_data_platform.ingestion.olist_synth_cdc seed` | Seeded | 0.4 s |
| Catalog database | `ensure_catalog_database` from `open_data_platform.lakehouse.medallion_build` | Created | 0.2 s |
| Source roles | `make source-roles` | Ready | 1.7 s |
| olist-synth-cdc extract | `python -m open_data_platform.ingestion.olist_synth_cdc extract` for `[2026-10-17, 2026-10-18)` | Written | 0.4 s |
| Bronze | `make live-bronze` | 18 tables, 24 raw objects promoted, 1,565,634 rows appended; 18 checks passed | 208.0 s |
| Silver | `make live-silver` | 18 tables written; 43 checks passed | 221.9 s |
| Gold | `make live-gold` | `dbt build` PASS=294 WARN=0 ERROR=0 SKIP=0 TOTAL=294: 55 table models and 239 schema tests | 38.1 s |
| Reconciliation | `make dbt-test-reconciliation` | PASS=56 WARN=0 ERROR=0 SKIP=0 TOTAL=56 | 530.3 s |

Bronze to Gold took 468.0 s (208.0 + 221.9 + 38.1). Inside `make live-gold`, `stage-quarantine` ran in 9.2 s and `dbt build` in 26.4 s.

Two steps are not in the documented path, and a fresh stack needs them ([ODP-129](https://github.com/FilipeOliveira94/open-data-platform/issues/129)):

- The Olist ingest requires Kaggle credentials even when it reuses the staged CSVs and downloads nothing. The run passed a placeholder `KAGGLE_API_TOKEN`; no request went to Kaggle.
- The extract records its window in the coverage ledger, which lives in the catalog database. That database is created by the first lakehouse step, so on empty volumes the extract wrote its raw objects and then failed. The run created the database with the project's own `ensure_catalog_database`, re-ran `make source-roles`, and ran the extract again with the same execution id, which overwrote the same raw keys.

## Data volume

| Store | Size on disk |
| --- | --- |
| Raw bucket `odp-raw` | 127,348 KiB (124.4 MiB) |
| Warehouse bucket `odp-warehouse` (Bronze, Silver, Gold, Iceberg metadata) | 113,148 KiB (110.5 MiB) |

Measured with `du -sk` on the MinIO data directory after the reconciliation step. A second measurement after Airflow started gave the same sizes and is saved in `.local/odp-126/bucket-du.txt`.

## Gold mart: marketplace delivery performance

`marketplace_operations.mart_delivery_performance` has one row per purchase month and customer state: 565 rows, 27 states, purchase months 2016-09 to 2018-10. Over the whole mart, 89,936 of 96,470 orders delivered with both dates were on time and 6,534 were late: an on-time rate of 93.2%. The rate counts delivered orders that have both a customer delivery date and an estimated date; every other order is excluded.

Sample output, a national roll-up by purchase year, through Trino. The query is `.local/odp-126/sample.sql`:

```sql
SELECT year(purchase_month) AS purchase_year,
       sum(delivered_with_both_dates), sum(on_time_count), sum(late_count),
       round(cast(sum(on_time_count) AS double) / sum(delivered_with_both_dates), 3)
FROM iceberg.marketplace_operations.mart_delivery_performance
GROUP BY 1 ORDER BY 1
```

| Purchase year | Delivered with both dates | On time | Late | On-time rate |
| --- | --- | --- | --- | --- |
| 2016 | 267 | 264 | 3 | 0.989 |
| 2017 | 43,426 | 40,973 | 2,453 | 0.944 |
| 2018 | 52,777 | 48,699 | 4,078 | 0.923 |

The three years sum to the mart totals above. The roll-up has no state or month cell, so no row describes a single buyer. The data is the Olist public dataset (CC BY-NC-SA 4.0); these counts are aggregates, not a copy of it.

The same totals were recorded on 2026-11-11 ([P2-09](phase-2-live-run.md#gold-row-counts)): the P3-17 and P3-18 changes since then did not move this mart.

## Gold row counts

From the `dbt build` log of this run, one line per model.

| Table | Rows |
| --- | --- |
| `brazil_geography.dim_municipality` | 5_571 |
| `brazil_geography.dim_zip_prefix` | 19_015 |
| `brazil_geography.fct_geography_quality_findings` | 8 |
| `catalog_commerce.dim_catalog_products` | 194 |
| `catalog_commerce.fct_catalog_quality_findings` | 1 |
| `catalog_commerce.fct_catalog_reviews` | 582 |
| `catalog_commerce.mart_catalog_prices` | 24 |
| `catalog_commerce.mart_catalog_review_patterns` | 108 |
| `customer_crm.dim_customers` | 96_096 |
| `customer_crm.fct_crm_quality_findings` | 894 |
| `customer_crm.fct_reviews` | 99_224 |
| `customer_crm.mart_customer_geography` | 4_020 |
| `customer_crm.mart_customer_retention` | 93_358 |
| `customer_crm.mart_review_drivers` | 269 |
| `gold_shared.dim_date` | 3_774 |
| `marketplace_operations.dim_products` | 32_951 |
| `marketplace_operations.dim_sellers` | 3_095 |
| `marketplace_operations.fct_operations_quality_findings` | 1_697 |
| `marketplace_operations.fct_order_items` | 112_650 |
| `marketplace_operations.fct_orders` | 99_441 |
| `marketplace_operations.fct_payments` | 103_886 |
| `marketplace_operations.mart_delivery_performance` | 565 |
| `marketplace_operations.mart_freight` | 107 |
| `marketplace_operations.mart_late_orders` | 6_534 |
| `marketplace_operations.mart_order_cancellations` | 122 |
| `marketplace_operations.mart_order_milestones` | 91 |
| `marketplace_operations.mart_payment_mix` | 28 |
| `marketplace_operations.mart_platform_sales` | 634 |
| `marketplace_operations.mart_seller_buyer_geography` | 60_921 |
| `marketplace_operations.mart_seller_performance` | 3_095 |
| `olist_synth_operations.dim_olist_synth_customers` | 1 |
| `olist_synth_operations.dim_olist_synth_sellers` | 2 |
| `olist_synth_operations.fct_olist_synth_order_items` | 1 |
| `olist_synth_operations.fct_olist_synth_orders` | 1 |
| `olist_synth_operations.fct_olist_synth_quality_findings` | 2 |
| `olist_synth_operations.mart_olist_synth_buyer_geography` | 1 |
| `olist_synth_operations.mart_olist_synth_cancellations` | 0 |
| `olist_synth_operations.mart_olist_synth_delivery_performance` | 1 |
| `olist_synth_operations.mart_olist_synth_freight` | 1 |
| `olist_synth_operations.mart_olist_synth_late_orders` | 0 |
| `olist_synth_operations.mart_olist_synth_order_milestones` | 1 |
| `olist_synth_operations.mart_olist_synth_platform_sales` | 1 |
| `olist_synth_operations.mart_olist_synth_seller_performance` | 1 |
| `seller_acquisition.fct_acquisition_quality_findings` | 523 |
| `seller_acquisition.fct_closed_deals` | 842 |
| `seller_acquisition.fct_leads` | 8_000 |
| `seller_acquisition.mart_lead_outcome` | 8_000 |
| `seller_acquisition.mart_marketing_acquisition` | 11 |
| `storefront_behavior.dim_storefront_products` | 50 |
| `storefront_behavior.dim_storefront_users` | 5 |
| `storefront_behavior.fct_storefront_events` | 100 |
| `storefront_behavior.fct_storefront_quality_findings` | 0 |
| `storefront_behavior.mart_storefront_product_behavior` | 50 |
| `storefront_behavior.mart_storefront_session` | 20 |
| `storefront_behavior.mart_storefront_user_behavior` | 5 |

## Not recorded

- Per-model build times are in the dbt log only; the site does not show them.
- CPU and memory use during the run were not measured (footprint: ODP-58).
