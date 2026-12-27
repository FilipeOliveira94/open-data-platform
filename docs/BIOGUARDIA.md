# BioGuardia: project context

BioGuardia is the big-data case of the Open Data Platform: 23 daily datasets (about 24M rows a day) and a telemetry stream (about 1M events an hour) from a fictitious environmental agency. All data is synthetic. The domain model is `docs/architecture/bioguardia-domain.md`.

This file holds Filipe's decisions for BioGuardia. Where an older doc or an issue disagrees with it, this file wins.

## Goal

Take all BioGuardia data through Gold, with reconciled marts that other tools can query. The daily batch ships first; the telemetry stream follows. Two AI projects are built on it: `governed-metrics-mcp` and `pipeline-oncall-agent`.

## Work order

### Stage 1: batch Gold

Milestone: [v0.3.0 BioGuardia batch Gold](https://github.com/FilipeOliveira94/open-data-platform/milestone/2). Target: ODP-94, ODP-95 and ODP-103 merged by 2026-12-20.

| Step | Issue | Work | Needs |
| --- | --- | --- | --- |
| 1 | ODP-94 | Contracts and landing ingestion, all 23 daily datasets | - |
| 2 | ODP-146 | Devices contract version 2 (`power_source`, before 2026-12-15) | 94 |
| 2 | ODP-95 | Bronze for the daily exports | 94 |
| 2 | ODP-133 | Incremental MERGE for `incremental_window` Silver (the pattern ODP-149 reuses) | - |
| 2 | ODP-148 | Incremental quarantine staging | - |
| 3 | ODP-149 | Silver for the daily exports | 95, 133, 148 |
| 3 | ODP-147 | Gold refresh per source | - |
| 4 | ODP-103 | Gold: biodiversity and patrol coverage | 149, 147 |
| 4 | ODP-157 | Gold: restoration and incidents | 103 |
| 5 | ODP-101 | Reconciliation of export totals (R1) and fines (R3) | 149, 103 |
| 5 | ODP-138 | Gold: deforestation alert response time | 149, 103 |

ODP-95 was split at planning (Filipe, 2026-12-09): the devices contract change (ODP-146), Bronze (ODP-95) and Silver (ODP-149), with ODP-133 first so the BioGuardia Silver reuses one incremental pattern. `governed-metrics-mcp` v0.1 needs steps 1 to 4 and the interfaces ODP-139, ODP-140 and ODP-141 (below). Step 5 adds to it. ODP-101 and ODP-102 were split into a batch and a stream issue: ODP-101 kept the batch part and ODP-102 the stream part; the new issues are ODP-138 (batch) and ODP-142 (stream). ODP-103 was split at planning (Filipe, 2026-12-11): biodiversity and patrol coverage, with the incremental Gold pattern and the boundary test (ODP-103), then restoration and incidents (ODP-157).

### Stage 2: streaming

Milestone: [v0.4.0 BioGuardia telemetry in Gold](https://github.com/FilipeOliveira94/open-data-platform/milestone/3). Delivered on 2026-12-26 with ODP-205.

| Step | Issue | Work | Needs |
| --- | --- | --- | --- |
| 1 | ODP-96 | SCD Type 2 dimensions (device calibration over time) | 95 |
| 1 | ODP-98 | Telemetry stream to Bronze | - |
| 2 | ODP-99 | Telemetry Silver and hourly aggregates | 96, 98 |
| 3 | ODP-142 | Reconciliation of stream completeness (R2) | 99 |
| 4 | ODP-203 | Telemetry alerts in Silver, and the build-mode measurement for the telemetry marts | 142, 199 |
| 5 | ODP-204 | Gold: watershed (river level and flood alerts, soil-moisture drought) | 142, 201, 203 |
| 6 | ODP-102 | Gold: wildfire (zone fire risk, fire detection) | 99, 142, 203, 204 |
| 6 | ODP-205 | Gold: hourly refresh of the watershed marts | 204 |

ODP-102 was split at planning (Filipe, 2026-12-23) into ODP-203, ODP-204, ODP-205 and itself, now wildfire only ([decision](epics/bioguardia-gold.md#decisions)).

## Data available

- The daily export, which every stack but the durable history below loads, starts on 2026-11-26, so early comparisons are by day or week, not by month. The generator is deterministic per date, so a longer history needs only an earlier start date and the load time.
- One durable history, loaded on 2026-12-24, covers export dates from 2026-11-01 to 2026-12-20 and telemetry from 2026-10-31 to 2026-12-21 at seed 7 and scale 0.1, landing to Gold, in its own Compose project `odp-bioguardia-history` with its data on `/home` ([BioGuardia Gold history](architecture/bioguardia-history.md), ODP-187). `governed-metrics-mcp` v0.1 is evaluated on it. Start it with `make bioguardia-history STEP=up`. No live check, refresh or rebuild may write to it.
- Do not mix scales in one set of volumes: the generator maps zones to reserves differently at each scale, so older activity moves to other reserves.
- A drop that fails its manifest checks lands nothing, so some dates have gaps. Gold shows the gap; it never fills it.

## Scope rules

- **Deferred, for all sources together:** PII protection (ODP-97), snapshot expiry (ODP-60), footprint (ODP-58). They do not block BioGuardia Gold. `DECISIONS.md`, the epic docs `bioguardia-gold` and `security-privacy`, and the issue dependencies match this since 2026-12-08.
- **Storage guard:** ODP-95 records storage per table after every refresh (`lakehouse_state.storage_bytes`); Bronze adds one file per table and drop and reads no history. ODP-149 writes Silver incrementally with merge-on-read and checks that storage over five drops grows with the data, not with history; if it does not, ODP-60 moves ahead of ODP-103.
- **Gold boundary:** aggregates and events, never a person's data. Gold never selects direct identifiers, free text, reporter coordinates, individual tracks, exact sensitive-species coordinates, images with people or `human_voice` detections. A test checks it (ODP-103 writes it; the other Gold issues extend it).
- Silver holds synthetic identifiers until ODP-97; this is listed under known limits.
- Pipelines never read the `odp-evaluation` bucket.

## Interfaces for the AI projects

| Interface | Issue | Used by |
| --- | --- | --- |
| dbt semantic models and metrics next to the Gold models | ODP-140 | `governed-metrics-mcp` |
| `manifest.json` and `semantic_manifest.json` published per Gold build ([layout](architecture/dbt-artifacts.md)) | ODP-139 | both |
| Read-only Trino user limited to BioGuardia Gold: `governed-metrics-mcp` over HTTPS with a password, `SELECT` on `bioguardia_*` through the `iceberg_readonly` catalog ([Trino access](architecture/trino-access.md)) | ODP-141 | `governed-metrics-mcp` |
| Structured logs, OpenLineage, runbooks, read-only accounts | ODP-54, ODP-219, ODP-220, ODP-57, ODP-217, ODP-218 | `pipeline-oncall-agent` |

The first three are the `metrics-access` epic; the last row is the `observability` epic, planned for v0.5.0, with ODP-218 from `metrics-access`.
