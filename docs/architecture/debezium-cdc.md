# Debezium CDC on the shared Kafka broker

Issue: [ODP-44](https://github.com/FilipeOliveira94/open-data-platform/issues/44) · Epic: [Streaming CDC](../epics/cdc-streaming.md) · Decisions: [ADR-0008](../decisions/0008-streaming-cdc.md), [ADR-0028](../decisions/0028-telemetry-message-broker.md)

Debezium Connect reads the `olist_synth` changes from PostgreSQL through the slot and publication of [ODP-43](postgres-logical-replication.md), and writes them to the Kafka broker that the BioGuardia telemetry already uses. There is no second Kafka. This page covers the worker, the connector, the topics and how to run them. The event schema and the consumer rules for order, duplicates, deletes, truncates and replay are in [CDC event schema](cdc-event-schema.md) (ODP-45); the Spark consumer comes in ODP-46.

## Versions

| Component | Version | Source |
| --- | --- | --- |
| Debezium Connect image | `quay.io/debezium/connect:3.7.1.Final`, pinned by digest `sha256:b1167848…89e4e` | `docker-compose.yml`; Debezium re-pushes its tags, so the digest is the pin |
| Kafka Connect runtime and clients | 4.3.1 | `/kafka/libs/connect-runtime-4.3.1.jar` and `kafka-clients-4.3.1.jar` in the image; `version.kafka` in the `v3.7.1.Final` tag's `pom.xml` |
| PostgreSQL connector | 3.7.1.Final, JDBC 42.7.13 | `/kafka/connect/debezium-connector-postgres/` in the image |
| Java | OpenJDK 25.0.5.1 | `java -version` in the image |
| Broker | Apache Kafka 4.3.2, KRaft, one node | ADR-0028 |
| PostgreSQL | 16.15, `wal_level=logical` | ODP-43 |

Compatibility: the Connect 4.3.1 clients and the 4.3.2 broker are the same minor release. Checked live on 2026-12-06: the worker started, used the topics that `kafka-init` created, ran the connector, took a snapshot, streamed inserts, updates and deletes, and resumed after a `docker kill`.

## Services and commands

| Service | Profile | Role |
| --- | --- | --- |
| `debezium` (`odp-debezium`) | `cdc` | The Connect worker, distributed mode, one task |
| `debezium-init` | `cdc` | One-shot: `PUT /connectors/olist-synth/config` from `docker/debezium/olist-synth-connector.json` |
| `kafka`, `kafka-init` | `streaming` | The shared broker and its topics (ADR-0028) |

`debezium` depends on `kafka`, so a command must enable both profiles. `docker compose --profile cdc up debezium` alone fails because the `kafka` service is not enabled. The make targets pass both:

| Command | What it does |
| --- | --- |
| `make cdc-up` | Runs `make source-roles` (roles and publication), starts PostgreSQL, Kafka, `kafka-init` and the worker, waits until the worker is healthy, then registers the connector. It can be repeated: the PUT re-applies the same config and keeps the stored offsets. |
| `make cdc-status` | The connector and task states and the slot row (`active`, `confirmed_flush_lsn`, `wal_status`, retained WAL). It prints states and positions only, never the config or a task trace. |
| `make cdc-stop` | Stops the worker. The slot, the offsets and the topics stay; the next `cdc-up` resumes where it stopped. |
| `make cdc-drop` | Stops the connector, deletes its offsets (`DELETE /connectors/olist-synth/offsets`), deletes the connector and drops the slot. The next `cdc-up` takes a new snapshot. It needs the worker running. A step that fails stops it before the slot is dropped, and a second run skips the steps already done. A connector deleted through the REST API instead of `cdc-drop` leaves its offsets behind; run `make cdc-up`, then `make cdc-drop`, so the offsets go too. Checked live on 2026-12-06: after `cdc-drop` and `cdc-up`, each table's topic held a new `r` event per row. |

Memory: the worker used 598 to 670 MiB (`docker stats`) with `-Xms256m -Xmx768m`, on a 16-core, 30 GiB WSL2 host with the four-table seed fixture. The broker used 313 MiB at the same time, with no telemetry producer running.

## Connector

`docker/debezium/olist-synth-connector.json`:

| Setting | Value | Why |
| --- | --- | --- |
| `plugin.name` | `pgoutput` | Built into PostgreSQL; nothing to install on the server |
| `slot.name` | `odp_cdc_olist_synth` | One slot, one connector |
| `publication.name`, `publication.autocreate.mode` | `odp_cdc_olist_synth`, `disabled` | Uses ODP-43's publication; `odp_cdc` does not own the tables and cannot create one |
| `database.user`, `database.password`, `database.dbname` | `${env:ODP_CDC_USER}`, `${env:ODP_CDC_PASSWORD}`, `${env:POSTGRES_DB}` | Resolved by the worker (see "Secrets") |
| `schema.include.list` | `olist_synth` | The four source tables |
| `topic.prefix` | `odp.cdc` | Topic names below |
| `snapshot.mode` | `initial` | One snapshot when the connector has no offsets, then streaming |
| `tombstones.on.delete` | `true` | A delete is followed by a null-value record with the same key, for compacting consumers |
| `decimal.handling.mode` | `string` | `numeric(12,2)` arrives as `"12.34"`; the default writes base64 bytes without the scale (ODP-45) |
| `skipped.operations` | `none` | A `TRUNCATE` arrives as an `op: "t"` event; the default skips it (ODP-45) |
| `heartbeat.interval.ms` | `10000` | See "Slot position" |
| `heartbeat.action.query`, `message.prefix.include.list` | `SELECT pg_logical_emit_message(false, 'odp-cdc-heartbeat', now()::text)`, `odp-cdc-heartbeat` | See "Slot position" |

Converters: JSON without embedded schemas (`KEY_CONVERTER`/`VALUE_CONVERTER` with `schemas.enable=false`). A key is the primary key as a JSON object, for example `{"seller_id": "…"}`. A value is the Debezium envelope: `before`, `after`, `source` and `op` (`r` snapshot, `c` insert, `u` update, `d` delete), plus `ts_ms`. There is no Schema Registry or Avro; the table contracts in `config/contracts/olist_synth_cdc/` describe the columns.

## Topics

`docker/kafka/create-topics.sh` (the `kafka-init` service) creates every topic. The broker has automatic topic creation off (ADR-0028), and the worker has Connect's own topic creation off (`CONNECT_TOPIC_CREATION_ENABLE=false`). A topic that does not exist fails the task, visibly, instead of being created with defaults.

| Topic | Partitions | Policy | Holds |
| --- | --- | --- | --- |
| `odp.cdc.olist_synth.sellers`, `.customers`, `.orders`, `.order_items` | 1 each | delete, `retention.ms` from `ODP_KAFKA_RETENTION_HOURS` (72 h), `retention.bytes` 1 GiB, whichever comes first | Change events of one table |
| `odp.cdc.message` | 1 | delete, 72 h, 64 MiB | The heartbeat messages (timestamps only) |
| `__debezium-heartbeat.odp.cdc` | 1 | delete, 72 h, 64 MiB | Debezium heartbeat records |
| `odp.cdc.connect.configs`, `.offsets`, `.status` | 1 each | compact | Connect's connector config, source offsets and status |

One partition per table keeps every change of a table in commit order. A table added to `olist_synth` joins the publication on its own (ODP-43), but its topic must be added to `create-topics.sh` first; until then the task fails.

Retention is time-based. A consumer that falls more than 72 hours behind loses events and must start again from a new snapshot (`make cdc-drop`, `make cdc-up`). The table topics stay time-retained, not compacted: compaction would drop the intermediate versions SCD Type 2 history needs ([replay](cdc-event-schema.md#replay), ODP-45).

## Secrets

- The connector config in git, in the REST API and in the `odp.cdc.connect.configs` topic holds `${env:ODP_CDC_PASSWORD}`, not the password. The worker resolves it at task start through Kafka's `EnvVarConfigProvider`, whose allowlist is `^(ODP_CDC_USER|ODP_CDC_PASSWORD|POSTGRES_DB)$`. Any other variable of the worker cannot be read through a connector config.
- `ODP_CDC_PASSWORD` reaches the worker as an environment variable from `.env` (placeholder in `.env.example`). It is visible to `docker inspect odp-debezium`, the same exposure as `POSTGRES_PASSWORD` on the `postgres` service. It is not in argv or a `CONNECT_*` variable, so the image's entrypoint does not print it.
- To rotate the password, change it in `.env` and run `make cdc-up`: `source-roles` sets it on the role, and Compose recreates the worker because its environment changed.
- `debezium-init` sends the file with `curl --data @file` and discards the response; its log is one status line.
- Checked live on 2026-12-06 with the placeholder password: absent from the config topic, the REST config, the worker log, the PostgreSQL log, `make cdc-status` and the `debezium-init` output. A value planted in a source row reached its topic and was absent from the worker log.
- `tests/unit/infrastructure/test_debezium_compose.py` checks the placeholders, the allowlist and which services receive the password.

The Connect REST API has no authentication. It has no host port; the make targets reach it with `docker compose exec`.

## Slot position

WAL is shared by the whole server. Airflow and the Iceberg catalog write to it all the time, while `olist_synth` can stay quiet for hours. Debezium confirms a slot position only when it processes an event from its own database, so the slot keeps all that WAL until the `max_slot_wal_keep_size=1GB` cap invalidates it. Heartbeat records alone do not help.

The connector runs `heartbeat.action.query` on each heartbeat. The query writes a non-transactional logical decoding message with `pg_logical_emit_message`. The message is decoded through the slot like a row change, Debezium writes it to `odp.cdc.message`, and the next offset commit (every 10 s) confirms the position. The message changes no table. `odp_cdc` needs no new privilege: PostgreSQL 16 grants `EXECUTE` on the function to `PUBLIC`.

Measured on 2026-12-06 (writes of about 140 MB of WAL each to a scratch database, `olist_synth` unchanged):

| Setup | Retained WAL after the writes | 55 s later |
| --- | --- | --- |
| Heartbeat records only | 418 MB | 418 MB; still 418 MB after another 150 s |
| Heartbeat message captured, before and after a worker restart (60 s offset commit at the time) | 832 MB and 417 MB | 160 bytes and 664 bytes |

Excluding the message prefix (`message.prefix.exclude.list`) did not work either: Debezium drops the event before it updates its offset. `test_slot_advances_while_another_database_writes` covers it.

## Health

- Compose: the worker's healthcheck calls `GET /connectors`, so it shows only that the REST API answers.
- Connector and task state are reported only by the REST API: `make cdc-status`. A FAILED task restarts with `docker compose --profile streaming --profile cdc exec debezium curl -X POST localhost:8083/connectors/olist-synth/restart?includeTasks=true`; the cause is in `docker logs odp-debezium`.
- A slot invalidated past the 1 GB cap shows `wal_status = lost` in `make cdc-status`, and the task fails until `make cdc-drop` and `make cdc-up` take a new snapshot.

## Delivery semantics up to Kafka

- Snapshot then stream: `snapshot.mode=initial` takes the snapshot once, while the connector has no stored offsets. A restart or a `docker kill` resumes from the offsets in `odp.cdc.connect.offsets` without a new snapshot (`test_killed_worker_resumes_from_offsets_without_new_snapshot`).
- At least once: offsets commit every 10 s (`OFFSET_FLUSH_INTERVAL_MS`, Connect's default is 60 s). Events written to Kafka after the last commit are sent again after a crash. A crash before the first commit after a snapshot runs the whole snapshot again: seen live on 2026-12-06, when a `docker kill` right after `cdc-up` re-sent every row as `r` events. Consumers must handle duplicates: [duplicate rule](cdc-event-schema.md#duplicates).
- A new snapshot (`cdc-drop`, `cdc-up`) sends every current row again as `r` events.
- `TRUNCATE` (the seed truncates the four tables) is published by ODP-43 and sent by the connector as one `t` event per table (`skipped.operations=none`, ODP-45): [truncate rule](cdc-event-schema.md#truncate).

## Checks

- Unit, in CI: `tests/unit/infrastructure/test_debezium_compose.py`.
- Integration, needs `make cdc-up`, not in CI: `uv run --group sources pytest -m integration tests/integration/infrastructure/test_debezium_cdc.py`. It checks the running state, a snapshot per table, insert, update and delete with a tombstone, resuming after `docker kill`, and the slot position under writes to another database. It writes scratch rows to `olist_synth.sellers` and deletes them.
