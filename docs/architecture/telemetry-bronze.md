# Telemetry stream to Bronze

Issue: [ODP-98](https://github.com/FilipeOliveira94/open-data-platform/issues/98) · Epic: [BioGuardia ingestion](../epics/bioguardia-ingest.md) · Source: [BioGuardia telemetry](../sources/bioguardia-telemetry.md) · Broker: [ADR-0028](../decisions/0028-telemetry-message-broker.md)

The Compose service `telemetry-bronze` reads the four BioGuardia telemetry topics with Spark Structured Streaming and appends every Kafka record to a Bronze Iceberg table, 24/7, outside Airflow. An hourly Airflow DAG reports on it and emits the Asset that the hourly Silver work (ODP-99) is scheduled on. It uses the P11-04 Spark–Kafka–Iceberg combination and the same launcher (`run_spark_kafka.sh`).

## Commands

```bash
make telemetry-bronze-up                              # Kafka, topics, producer, and the stream service
make telemetry-bronze ARGS=status                     # checkpoint batch ids and rows per table
make telemetry-bronze-stop                            # docker stop; a batch cut short is replayed at the next start
make telemetry-bronze ARGS=drain                      # service stopped: read what Kafka holds now, then exit
make telemetry-bronze ARGS=check                      # per partition: offsets, gaps, duplicates; ids per table
make telemetry-bronze ARGS="drain --allow-data-loss"  # recovery after a stop longer than Kafka's retention
make telemetry-bronze-drill STEP=measure|restart|crash|airflow-down|edge|all
```

`status`, `check` and `drain` run as one-off containers of the same service. `drain` and `drop-scratch` take the namespace's lock, so they refuse while the service runs (`FAIL another process writes namespace bronze; stop it first`). Output is counts, ids, offsets and times only, for example `telemetry_bronze: health batch 12: rows 16201, 2100 ms, end {...}`.

## Tables

| Table | Topic | Partitions (Kafka) | Identifier column |
| --- | --- | --- | --- |
| `bronze.bioguardia_telemetry__readings` | `bioguardia.telemetry.readings.v1` | 6 | `event_id` |
| `bronze.bioguardia_telemetry__health` | `bioguardia.telemetry.health.v1` | 3 | `event_id` |
| `bronze.bioguardia_telemetry__alerts` | `bioguardia.telemetry.alerts.v1` | 3 | `event_id` |
| `bronze.bioguardia_telemetry__gateway` | `bioguardia.telemetry.gateway.v1` | 1 | `record_id` |

Grain: one row per Kafka record. Key: `(topic, kafka_partition, kafka_offset)`. Iceberg format 2, `PARTITIONED BY (event_day)`, location `s3a://<warehouse>/bronze/bioguardia_telemetry/<dataset>`. The tables have no data contract: Bronze reads nothing from the message but its identifier and event time, and the message fields are parsed and contracted in Silver (ODP-99). They are the only Bronze tables without `dt` and `execution_id`; no batch step reads or writes them.

| Column | Type | Meaning |
| --- | --- | --- |
| `topic`, `kafka_partition`, `kafka_offset` | string, int, bigint, required | Where the record is in Kafka |
| `kafka_ts` | timestamp, required | Kafka `CreateTime`: when the gateway sent it (ingestion time at the broker) |
| `kafka_key` | binary | The message key (`device_id`, or `record_id` on the gateway topic) |
| `payload` | binary | The message value, byte for byte; null for a record with a null value |
| `event_id` / `record_id` | string | `$.event_id` (`$.record_id` on the gateway table); null when the payload is not JSON or lacks it |
| `event_time` | timestamp | `$.event_time` parsed as UTC with the producer's pattern `yyyy-MM-dd'T'HH:mm:ss.SSSX`, which takes one to three fraction digits; null when absent or in another form (`...:00Z` and `...:00.1234Z` included; `try_to_timestamp` returns null for them, it does not fail the batch). Always null on the gateway table |
| `event_day` | date, required | UTC day of `event_time`, else of `kafka_ts`. A device with a skewed clock lands in the day its clock says (2000-01-01 included) |
| `_ingested_at` | timestamp, required | Processing time: when the micro-batch ran, one value per batch |

Nothing is filtered: a record whose payload does not parse lands with nulls and its bytes. Rows enter as data frames; no SQL text holds a value (AGENTS.md §8).

## How it runs

- One SparkSession (`local[2]`, 2 GiB driver) holds four queries, one per topic, each with its own checkpoint under `/opt/odp/checkpoints/<namespace>/<dataset>` on the volume `odp_stream_checkpoints`. The volume is not under the work root, which `prune-work` clears ([ODP-181](https://github.com/FilipeOliveira94/open-data-platform/issues/181)).
- Each query reads its topic from the checkpoint (a new checkpoint starts at the earliest offset Kafka retains), bounded by `maxOffsetsPerTrigger` (`ODP_TELEMETRY_MAX_OFFSETS_PER_TRIGGER`, default 500,000), repartitions the batch by `event_day` so each day gets one file per commit, and appends through the Iceberg streaming sink: one Iceberg commit per micro-batch.
- The trigger is processing time, `ODP_TELEMETRY_TRIGGER_SECONDS` (default 120, chosen from the measurement below). Spark's continuous processing mode does not support the Iceberg sink.
- After every batch, and every idle report, the driver writes each query's progress (batch id, committed end offsets, the broker's latest offsets when the batch was planned, rows, batch time) to `/opt/odp/checkpoints/<namespace>/progress/<dataset>.json`. The hourly report and the container health check read it.
- If one query fails, the driver stops the others and exits 1. `telemetry_bronze_service.py`, which started it, then ends the log with one [failure line](failure-log.md#who-writes-it) and exits too. The container's entry point, `service_log.py`, runs both and [keeps the log in MinIO](service-log.md) for 30 days. `restart: unless-stopped` starts it again and each query resumes from its checkpoint. `init: true` keeps the driver JVM off PID 1.
- The service has no Airflow dependency and needs only Kafka, MinIO and PostgreSQL (the Iceberg catalog).

### Delivery

At-least-once; there is no exactly-once claim. A batch that was planned and not committed is read again at the next start. If its Iceberg commit had already happened, the sink skips the epoch (same query id and epoch id, P11-04), so no offset lands twice; the skipped epoch's data files stay as orphans until ODP-60 removes them. The producer's own duplicates (retransmissions, re-sends after a producer restart) are different offsets with the same `event_id`: Bronze keeps them, and Silver (ODP-99) deduplicates by `event_id`.

### Data loss beyond retention

`failOnDataLoss` is on. If the service is down longer than Kafka keeps the backlog (`ODP_KAFKA_RETENTION_HOURS`, 72), the query fails with `FAIL data loss on <topic> partition <p>` and the container keeps restarting; nothing lands silently. Recovery: `make telemetry-bronze-stop`, then `make telemetry-bronze ARGS="drain --allow-data-loss"` (Spark skips to the earliest retained offset), `make telemetry-bronze ARGS=check` (prints the missing offset ranges), and `make telemetry-bronze-up`. The gap is then unexplained loss in R2 (ODP-142).

### Landing floor

A new checkpoint starts at the earliest offset Kafka still retains, so events older than the retention at the first start are never landed. R2 starts its comparison at the first landed `kafka_ts` of each partition, which `check` prints. `check` finds gaps from the first landed offset on; it does not compare that offset with the broker's earliest one, so it cannot tell a floor from a head that was never read. `check --from-start` does: it fails on a partition that does not start at offset 0. The [backfill of past days](telemetry-backfill.md) uses it, on topics it filled itself.

## Hourly landing report

`telemetry_bronze_hourly` (created paused, hourly, UTC, `catchup` false) runs `python -m open_data_platform.streaming.telemetry_landing report --interval-end <data_interval_end>`. Without Spark or Trino, it reads each table's Iceberg metadata from the catalog and the progress files (the Airflow services mount the checkpoint volume read-only), and stores:

| Table (`lakehouse_state`) | Grain | Columns |
| --- | --- | --- |
| `telemetry_landing` | hour and dataset | snapshots, rows, data files and bytes added in the hour (snapshot summaries), last snapshot id |
| `telemetry_offsets` | run, dataset and Kafka partition | committed end offset, broker latest offset, lag, batch id, progress time |

A manual run has no data interval in Airflow 3; it takes its trigger time as the interval end and so reports the hours before the trigger's hour, as the scheduled run due in that hour does. Hours come from snapshot history, so a re-run gives the same numbers, and a run reports every hour since the last stored one (at most 72): hours missed while Airflow was down are filled by its next run. The run fails without retries (exit 78) when a query has not reported for `ODP_TELEMETRY_STALE_MINUTES` (15) or readings or health committed nothing in that time. Then no Asset is emitted. Otherwise the task emits `bronze_bioguardia_telemetry` (`odp-bronze://bioguardia_telemetry`).

The lag is what the consumer saw when it planned its last batch. While the service is down, the lag is not measured; the stale check fires instead.

## Live check (2026-12-20)

Own Compose stack on fresh volumes, 16 cores, 30 GB RAM; producer at scale 1, seed 7 ([source](../sources/bioguardia-telemetry.md)). Steps are `make telemetry-bronze-drill STEP=...` (`scripts/odp_98_telemetry_drill.sh`). Each `verify` pauses the producer, stops the service, drains to the broker's end offsets and runs `check --broker-end`: every partition must hold every offset from its first landed one to the broker's end, once.

| Step | Result |
| --- | --- |
| D1 measure, 20 min per trigger | 60 s: readings p50 2,244 ms, p95 2,446 ms, 21 commits, 188,767 rows; health p95 2,471 ms. 120 s: readings p50 1,769 ms, p95 2,564 ms, 10 commits, 179,444 rows; health p95 2,348 ms. 300 s: readings p95 3,283 ms, 4 commits, 179,624 rows; health p95 2,557 ms. One data file per commit at every trigger. Driver memory at most 1.88, 1.71 and 1.59 GiB. CPU was sampled once a minute and mostly fell between batches, so it is not reported |
| Trigger choice | Every trigger keeps p95 well under a quarter of its interval, so 60 s would do. The default is 120 s: half the files and snapshots of 60 s while there is no expiry or compaction (ODP-60, ODP-104), and the consumer (ODP-99) runs hourly |
| D2 lock | `drain` while the service runs: refused, `FAIL another process writes namespace bronze; stop it first` |
| D2 10-minute stop | Lag 0 at the first sample, 61 s after the start; `verify`: 0 problems (readings 3,659,041 offsets over 6 partitions, health 3,259,210 over 3) |
| D3 crash | Driver JVM killed with SIGKILL during readings batch 201; Compose restarted it (restart count 0 to 1). The kill landed before the Iceberg commit, so the batch was replayed and no epoch was skipped; the skip path itself is P11-04's proof. Orphan data files 0 on all four tables. `verify`: 0 problems (3,716,260 and 3,310,429 offsets) |
| Unplanned stop | Docker stopped every container from about 17:35Z to 19:29Z. The stream and producer came back on their restart policy, failed until PostgreSQL and MinIO were started, then caught up in three batches of at most 500,000 rows (`maxOffsetsPerTrigger`). The D4 `verify` below covers that window |
| D4 Airflow down 15 min | No Airflow container running; readings and health committed 8 times each (120 s apart), alerts once. `verify`: 0 problems (4,991,134 and 4,447,640 offsets) |
| D5 edge cases (scratch topic and namespace) | 11 synthetic records landed as expected, payload hash included: valid; device clock at 2000-01-01; late day; no, bad, 4-digit-fraction `event_time` (null, Kafka day); 1-digit fraction (parsed); malformed JSON; not UTF-8; null value; null key. Records 11 to 13 deleted unread: `drain` failed with `FAIL data loss on odp.scratch.odp98.edge partition 0` and wrote nothing; `drain --allow-data-loss` landed the rest, and `check` reported the gap `11..13` |
| Hourly DAG | Runs for 18:00 and 19:00 succeeded and emitted the Asset. 18:00 recorded 0 commits on every table (the unplanned stop); 19:00 recorded readings 17 snapshots and 1,217,762 rows and health 17 and 1,086,548, equal to the table's `$snapshots` in Trino for that hour. A manual run rewrote 19:00 with the same numbers |
| Stale | Service stopped 16 minutes, then a manual run: `STALE` for every query's progress and for readings' and health's last commit, the task failed once with exit 78 and no retry, and no Asset event was emitted |

## Limits

- Snapshots are not expired (ODP-60). Each table gets one snapshot per non-empty micro-batch, and `metadata.json` lists all of them. Old `metadata.json` files are deleted (`write.metadata.delete-after-commit.enabled`, 50 kept). Compaction, snapshot expiry and orphan-file cleanup are ODP-104 and ODP-60. Expiry must keep each table's latest snapshot that carries a streaming epoch id: the sink finds the last committed epoch in snapshot history, and without it a replayed batch would land twice. The hourly report counts `append` snapshots only, so a compaction does not add rows or hide a stalled stream.
- Data files are small: one per event day per commit (see the measurement).
- One broker with replication factor 1 (ADR-0028): losing the Kafka volume loses the backlog.
