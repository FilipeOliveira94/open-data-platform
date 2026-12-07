# ADR-0014: Batch vs streaming coexistence

| Field | Value |
| --- | --- |
| Status | `proposed` |
| Date opened | 2026-10-15 |
| Date decided | — |
| Owner | Platform architect |
| Index ID | D-014 |
| Related issues | Cross-cutting; P1-06, P3-04, P3-05, Phase 4, P4-07, ODP-46, ODP-134 |
| Supersedes | — |
| Superseded by | — |

## Context / problem

Teams often collapse CDC and scheduled loads into one story. This platform must demonstrate **three distinct update patterns** with clear when-to-use guidance.

## Decision

Keep **daily batch**, **weekly batch**, and **streaming CDC** as separate, documented paths. CDC does **not** replace scheduled batch. After CDC is introduced, verify batch paths still work (P4-07). Document lag expectations and reconciliation approach when both paths land overlapping entities.

### Table ownership (ODP-46, 2026-12-07)

Each Iceberg table has exactly one writer process. Neither path writes the other's tables, so a CDC replay can never overwrite a batch table, and a batch rebuild can never replace a stream table.

| Writer | Tables | How it writes |
| --- | --- | --- |
| Batch refresh (`medallion_build`, Airflow DAGs, `make live-*`) | `bronze.*`, `silver.*`, `silver_audit.*` | Bronze `MERGE` of new raw objects; Silver atomic replace per dataset ([ADR-0024](0024-incremental-lakehouse-refresh.md)) |
| dbt (`dbt build`) | The Gold schemas, for example `olist_synth_operations` | dbt models over batch Silver |
| CDC consumer (`make cdc-stream`) | `stream.*`: `olist_synth__{sellers,customers,orders,order_items}`, `olist_synth__changes`, `olist_synth__floors`, `olist_synth__rebuilds` | Guarded `MERGE` per micro-batch and an append-only change log ([CDC stream consumer](../architecture/cdc-stream-consumer.md)) |

How Gold reads both:

- Today Gold reads only batch Silver. No mart reads a `stream` table.
- [ODP-134](https://github.com/FilipeOliveira94/open-data-platform/issues/134) adds the first marts over the stream's current-state tables. They live in their own schema, beside the batch marts, never in place of them.
- A reader of a current-state table filters `_cdc_deleted = false`.
- A reader of the change log filters on the current `rebuild_id` (`olist_synth__rebuilds`).
- SCD Type 2 ([ODP-50](https://github.com/FilipeOliveira94/open-data-platform/issues/50)) builds on those marts and on the change log.
- Comparing the two paths is [ODP-52](https://github.com/FilipeOliveira94/open-data-platform/issues/52)'s job.

`tests/unit/streaming/test_cdc_stream_job.py` fails when a batch module, a dbt model or a batch runner names a `stream.` table, or when the consumer names another namespace. The consumer accepts only the namespace `stream` or a `stream_<suffix>` scratch namespace for tests.

## Alternatives considered

| Option | Pros | Cons | Why not (if rejected) |
| --- | --- | --- | --- |
| Three distinct patterns (chosen) | Honest ops story; matches roadmap | More pipelines to maintain | — |
| CDC only | One path | Loses cadence/watermark batch demos | Rejected |
| Batch only | Simpler | Misses CDC/streaming requirement | Rejected |
| Dual-write without reconciliation | Looks complete | Silent divergence risk | Rejected |

## Consequences and trade-offs

- D-007 and D-008 implement the paths; this ADR owns the coexistence policy.
- Exactly-once end-to-end remains unclaimed without proof (D-008).

## Evidence / validation

None yet — enforced when Phase 3 and 4 exist.

## Revisit when

Product requirements change lag SLOs; update this ADR and runbooks together.
