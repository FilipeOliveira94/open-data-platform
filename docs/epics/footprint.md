# Resource footprint

Epic issue: [ODP-118](https://github.com/FilipeOliveira94/open-data-platform/issues/118) · Slug: `footprint`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

The resources the local stack uses are measured and kept within stated bounds.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. It holds the Phase 5 footprint and retention work (P5-05, P5-07) and the Phase 11 skew work (P11-11).
- FinOps here is the local resource footprint with the machine cost to run it, not a cloud bill ([ADR-0029](../decisions/0029-open-source-only-platform.md)).
- The footprint records measured CPU, memory, disk and MinIO/Iceberg storage per service and run duration per layer for a documented run. The machine cost to run states its hardware and electricity assumptions and is labeled an estimate.
- Iceberg snapshots past the retention named in the footprint document are expired and orphan Parquet files removed, with counts recorded.
- 2026-12-08 (Filipe, [`docs/BIOGUARDIA.md`](../BIOGUARDIA.md)): the footprint (ODP-58) and snapshot expiry (ODP-60) are deferred for all sources together and do not block BioGuardia Gold. Guard: ODP-95 records storage per layer over five BioGuardia drops; if it grows with history rather than with the data, ODP-60 moves ahead of ODP-103.

## Reports

None yet.

## User feedback

None recorded yet.

## Contributing factors

- `security-privacy` (PII protection) and `bioguardia-ingest` (telemetry storage maintenance) wait for snapshot expiry.
- Skew is measured on the BioGuardia daily exports and telemetry.

## Limitations

- Figures come from measurements on a stated machine; estimates are labeled estimates.

## Risks

- Expiring snapshots or deleting files a reader or a rollback still needs (`hi:table-data`).
