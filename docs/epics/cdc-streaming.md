# Streaming CDC

Epic issue: [ODP-113](https://github.com/FilipeOliveira94/open-data-platform/issues/113) · Slug: `cdc-streaming`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

PostgreSQL row changes reach the lakehouse continuously through logical replication, Debezium, Kafka and Spark Structured Streaming with explicit delete, duplicate, ordering and replay semantics.

## Decisions

- 2026-12-02: epic created at the epics migration ([proposal](../history/epics-migration.md)); scope and acceptance moved from the phase-era roadmap into each issue body. Phase 4 of [`ROADMAP-phases.md`](../history/ROADMAP-phases.md) had the goal, the out-of-scope list and the acceptance this epic keeps.
- CDC complements the daily and weekly batch; it never replaces them ([ADR-0014](../decisions/0014-batch-vs-streaming-coexistence.md), `proposed`). Batch uses windowed extracts and Airflow; CDC uses logical replication.
- The stack is logical replication, Debezium, Kafka and Spark Structured Streaming ([ADR-0008](../decisions/0008-streaming-cdc.md), `proposed`). The Kafka 4.3.2 broker is shared with the BioGuardia telemetry ([ADR-0028](../decisions/0028-telemetry-message-broker.md), approved).
- Never claim end-to-end exactly-once without a written proof for the specific path.
- 2026-12-04, ODP-43: the replicated source stays on the shared PostgreSQL server, in `POSTGRES_DB`, apart from the Airflow and catalog databases; a separate source server, for more uses than CDC, is [ODP-127](https://github.com/FilipeOliveira94/open-data-platform/issues/127) (Filipe). The server runs `wal_level=logical` with `max_slot_wal_keep_size=1GB`, so an abandoned slot cannot fill the shared disk; a slot past the cap is invalidated and Debezium snapshots again. The batch extract reads as `odp_source_reader`, Debezium connects as `odp_cdc`, and the publication `odp_cdc_olist_synth` covers the `olist_synth` schema ([details](../architecture/postgres-logical-replication.md)).
- 2026-12-06, ODP-44: Debezium Connect 3.7.1.Final (Kafka Connect 4.3.1), pinned by digest, runs on the shared 4.3.2 broker in Compose profile `cdc`. `kafka-init` creates every CDC topic, one partition per `olist_synth` table, with 72-hour time retention; Connect's own topic creation is off. The password reaches the connector only as `${env:ODP_CDC_PASSWORD}` through `EnvVarConfigProvider`. Heartbeat records alone did not move the slot while only other databases wrote WAL, so the connector's heartbeat query emits a logical decoding message (`pg_logical_emit_message`, no table write, no new grant) that Debezium captures ([details](../architecture/debezium-cdc.md)).
- 2026-12-06, ODP-45: the change events are JSON with `numeric` as decimal strings (`decimal.handling.mode=string`) and `TRUNCATE` published as `op: "t"` (`skipped.operations=none`, Filipe). Consumers order and deduplicate per key on `source.sequence`, not `source.lsn`, which went down along the topic when two transactions interleaved; a `t` clears its table and sets a floor that rejects re-sent older events. The table topics stay time-retained (72 h), not compacted, so SCD Type 2 keeps every version; a consumer further behind rebuilds from a new snapshot (Filipe). `make cdc-demo` shows insert, update and delete on each topic ([event schema](../architecture/cdc-event-schema.md)).
- 2026-12-07, ODP-46 (Filipe): the consumer's state goes in the stream's own tables. It writes the `stream` namespace only, and [ADR-0014](../decisions/0014-batch-vs-streaming-coexistence.md#table-ownership-odp-46-2026-12-07) records each table's single writer.
  - Gold over the stream comes before SCD Type 2: [ODP-134](https://github.com/FilipeOliveira94/open-data-platform/issues/134) blocks ODP-50.
  - The incremental Silver `MERGE` (review R11) and the `WriteMode` placeholders (T5) moved to [ODP-133](https://github.com/FilipeOliveira94/open-data-platform/issues/133), which reuses ODP-46's guarded `MERGE`.
  - The change log keeps every event with its `pii` columns, like Bronze.
  - A rebuild starts from the time the old connector was dropped (Kafka `CreateTime`), not from a snapshot marker ([consumer](../architecture/cdc-stream-consumer.md)).
- 2026-12-02: the live run fixes and redeploys any site page that disagrees with its result (Filipe; it absorbs the retired "Phase 4 documentation and status" issue #53).
- 2026-12-08 (Filipe): BioGuardia batch Gold became the priority ([`docs/BIOGUARDIA.md`](../BIOGUARDIA.md)). The CDC milestone closed on what ODP-43 to ODP-46 delivered, as v0.2.0 PostgreSQL changes stream into the lakehouse; ODP-47 to ODP-52 and ODP-133 to ODP-135 moved to unscheduled work.
  - Parked runtime: `make cdc-drop` deletes the connector, its offsets and the replication slot, so no slot holds WAL on the shared server while nothing reads it (a stopped connector keeps its slot until the 1 GB cap invalidates it). The Kafka topics expire after 72 hours; the `stream.*` tables and the change log stay.
  - Resuming: `make cdc-up`, then `make cdc-stream-rebuild` (a new snapshot), before ODP-134 or any other CDC issue starts.

## Reports

- 2026-11-28, P11-04: Spark 3.5.8 with `spark-sql-kafka-0-10_2.12:3.5.8` reads Kafka 4.3.2 into an Iceberg table and resumes from its checkpoint after a clean stop, a replayed commit and a SIGKILL ([ADR-0028](../decisions/0028-telemetry-message-broker.md#evidence--validation)).

## User feedback

None recorded yet.

## Contributing factors

- The batch path in `lakehouse` must keep working; the CDC milestone includes a batch regression check.
- The replicated source must stay separate from platform state (Airflow metadata, the Iceberg catalog, the promotion registry, the coverage ledger), with least-privilege roles for the batch extract and Debezium ([review R12](../history/reviews/2026-11-21-verified-issues-review.md)).

## Limitations

- On the batch path a hard delete in the source is invisible: a windowed extract filters on `updated_at`. Deleted rows stay in batch Silver and Gold. The stream tables apply deletes (ODP-46), and Gold reads them from ODP-134 on.
- The stream tables keep soft-deleted keys, and they get no snapshot expiry or compaction yet ([consumer limitations](../architecture/cdc-stream-consumer.md#limitations)).
- Out of scope: using CDC instead of the scheduled batch loads; breaking the validated batch path.

## Risks

- Duplicates, out-of-order events and replays corrupting the sink (`hi:cdc-semantics`).
- SCD Type 2 history written wrong or lost on replay (`hi:table-data`).
