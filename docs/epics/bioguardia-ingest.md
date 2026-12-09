# BioGuardia ingestion

Epic issue: [ODP-123](https://github.com/FilipeOliveira94/open-data-platform/issues/123) · Slug: `bioguardia-ingest`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

The BioGuardia daily exports and telemetry stream land in Bronze and Silver with their change types, deletes and history intact.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. Phase 11 of [`ROADMAP-phases.md`](../history/ROADMAP-phases.md) had the goal and rules this epic keeps for landing, Bronze, Silver, SCD Type 2, telemetry, storage maintenance and the outage drills.
- Two synthetic feeds of a fictitious environmental agency: a daily operational export of about 24M rows (357 MB gzip, at most 2 GB) and a telemetry stream of about 1M events per hour that runs 24/7 without Airflow ([domain model](../architecture/bioguardia-domain.md), [ADR-0027](../decisions/0027-bioguardia-synthetic-sources.md), [ADR-0028](../decisions/0028-telemetry-message-broker.md)).
- Every pipeline issue answers each row of the [pipeline design checklist](../pipeline-design-checklist.md) with its evidence, or "not applicable" with a reason. Ingestion never reads the `odp-evaluation` bucket; tests and evidence compare findings to it.
- A drop lands in raw only after its manifest checks pass; a defective drop is reported and lands nothing; a version 2 supersedes version 1.
- SCD Type 2 dimensions use business effective times; stream readings use the calibration valid at event time.
- 2026-12-08 (Filipe, [`docs/BIOGUARDIA.md`](../BIOGUARDIA.md)): the daily exports go first. ODP-94 and ODP-95 are Stage 1 (milestone v0.3.0 BioGuardia batch Gold); ODP-96, ODP-98 and ODP-99 are Stage 2 (v0.4.0 BioGuardia telemetry in Gold); ODP-104 and ODP-105 stay unscheduled. ODP-94 also lands each drop's `_manifest.json` in raw, so reconciliation R1 has its control totals. ODP-95 adds the BioGuardia raw Assets to `transform_lakehouse` and writes append and change tables incrementally, because snapshot expiry (ODP-60) is deferred; if its storage over five drops grows with history, ODP-60 moves ahead of ODP-103.
- 2026-12-09 (Filipe, ODP-94 plan): raw `dt=` is the export date and the execution id is `<date>-v<N>`; raw keeps the gzip files byte for byte; the manifest lands as dataset `export_manifest`, whose `_COMPLETE` is written last and marks the drop landed. Each run also lands a released version 2 of the previous seven dates; ODP-95 applies "version 2 supersedes version 1". `pii` marks identity numbers, names, contacts, personal coordinates and free text (21 columns); surrogate ids such as `staff_id` and `citizen_id` stay internal. Until ODP-95, `LANDING_ONLY_SOURCES` keeps BioGuardia out of Bronze, Silver and reconciliation, and a `devices` drop with schema version 2 fails the landing.

## Reports

- 2026-11-26 to 2026-11-28: the export generator (P11-02), the Kafka broker and producer (P11-03) and the Spark–Kafka proof (P11-04) are verified ([status log](../history/status-log.md)).

## User feedback

None recorded yet.

## Contributing factors

- Telemetry storage maintenance waits for the snapshot expiry of `footprint`; PII protection is `security-privacy`.
- The shared Kafka broker also carries the CDC path.

## Limitations

- Silver holds the synthetic direct identifiers and free text until PII protection (ODP-97), deferred on 2026-12-08.

- Out of scope: binary media (audio, camera-trap images, rasters, LiDAR); Schema Registry and Avro; Kafka authentication, TLS and multi-broker replication; real personal data or real species data; an exactly-once claim without a written proof.

## Risks

- A refresh that loses, duplicates or mis-versions rows at volume (`hi:table-data`).
