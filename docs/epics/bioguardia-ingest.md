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
- 2026-12-09 (Filipe, ODP-146 plan): one contract version accepts several source schema versions. A field the source adds later carries `since_schema_version` (nullable, not a key), and the landing checks each file against the fields of its manifest's `schema_version`; `devices` is contract version 2 and accepts schema versions 1 and 2 ([data contracts](../architecture/data-contracts.md#evolution)). Filipe chose this over a hard cutover to a contract that requires the column.
- 2026-12-09 (Filipe, ODP-95 plan): ODP-95 is split into ODP-146 (devices contract version 2), ODP-95 (Bronze) and ODP-149 (Silver); ODP-133 goes first so ODP-149 reuses one incremental Silver pattern, and ODP-147 and ODP-148 are new. Bronze reads the drops with Spark from the gzip files, partitioned by `(dt, execution_id)` with one `INSERT OVERWRITE` per execution ([ADR-0026](../decisions/0026-bronze-partitions-and-run-metadata.md) amendment, [BioGuardia Bronze](../architecture/airflow-local.md#bioguardia-bronze-odp-95)); `export_manifest` is a Bronze table; storage per table is recorded after each refresh. Silver will use merge-on-read; delete-file compaction joins ODP-60. `BRONZE_ONLY_SOURCES` keeps BioGuardia out of Silver until ODP-149.
- 2026-12-10 (Filipe, ODP-149 plan): Silver merges each drop once it is whole in Bronze, one table at a time, merge-on-read ([BioGuardia drops](../architecture/silver-layer.md#bioguardia-drops-odp-149)). A version 2 supersedes all of version 1 of its date; a change-table key that version 2 drops, or moves to an older `updated_at`, goes back to its greatest row among the executions in force, and a key a dropped version-1 tombstone deleted comes back the same way. `_event_day` is the agency's local `-03:00` business day; `fine_payments` uses `paid_on`. The change-table `MERGE` reading the whole Silver change table is a stated limit. Not split. `BRONZE_ONLY_SOURCES` is removed.

## Reports

- 2026-11-26 to 2026-11-28: the export generator (P11-02), the Kafka broker and producer (P11-03) and the Spark–Kafka proof (P11-04) are verified ([status log](../history/status-log.md)).
- 2026-12-09, ODP-95 Bronze live check (own Compose stack, 16 cores, 30 GB RAM, seed 7). Drops 2026-10-01 to 10-05 at scale 0.1 (about 2.2M ops rows each), version 2 of 10-01 landed with 10-02, and 10-06 at scale 1 (23.8M rows): 154 table executions equal their manifest rows, none outside the manifest (`scripts/odp_95_bronze_check.sh`). A refresh with nothing new skips in 1.4 s. A Spark write killed mid-run left the killed table without the drop and the drop unregistered; the retry wrote only the unfinished tables. Bronze equals the P3-13 parser record by record on 18 table executions, CSV with free text, JSONL with numbers and quarantine reasons (`scripts/odp_95_bronze_parity.py`). Incremental writes add one file per table and drop and scan none. Bronze storage (`lakehouse_state.storage_bytes`, 25 tables) grows with the records, not with the number of drops: after 10-03, 88 MB stored and 86 MB live for 8.8M records; after 10-05, 132 and 129 MB for 13.2M; after 10-07 (with the scale-1 drop), 376 and 372 MB for 39.3M; about 10 bytes per record each time, no delete files. Bronze alone does not settle the ODP-60 question; ODP-149 measures Silver. Defect days 10-12 (missing file) and 11-25 (truncated file) are rejected at landing and never reach Bronze. Schema change: with an uncommitted `devices` contract that has `power_source` (the committed one is ODP-146) and `ODP_BIOGUARDIA_SCHEMA_V2_FROM=2026-10-07`, the 10-07 drop added the column with one `ALTER TABLE ... ADD COLUMNS`; its 3,375 rows carry it and the seven older executions read NULL. The per-partition count check ran on every write, and a planted wrong count failed the Spark script.
- 2026-12-09, ODP-95 measurement (`scripts/odp_95_measure.py`, `acoustic_detections`). Scale 0.1, 1.75M records: Spark-native 10.9 s, 1.1 GiB peak RSS; the P3-13 parse alone 7.2 s, 2.8 GiB. Scale 1, 19.07M records (2.25 GB CSV): Spark-native 75.3 s, 2.45 GiB (the driver is capped at 2 GB). The P3-13 parse at scale 1 is not run; a linear estimate is about 28 GiB, near this machine's memory. A full scale-1 drop takes 422 s through Bronze, about 16 s of it per table for the Spark start-up of each of the 22 scripts.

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
