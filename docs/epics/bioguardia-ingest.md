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

## Reports

- 2026-11-26 to 2026-11-28: the export generator (P11-02), the Kafka broker and producer (P11-03) and the Spark–Kafka proof (P11-04) are verified ([status log](../history/status-log.md)).

## User feedback

None recorded yet.

## Contributing factors

- Telemetry storage maintenance waits for the snapshot expiry of `footprint`; PII protection is `security-privacy`.
- The shared Kafka broker also carries the CDC path.

## Limitations

- Out of scope: binary media (audio, camera-trap images, rasters, LiDAR); Schema Registry and Avro; Kafka authentication, TLS and multi-broker replication; real personal data or real species data; an exactly-once claim without a written proof.

## Risks

- A refresh that loses, duplicates or mis-versions rows at volume (`hi:table-data`).
