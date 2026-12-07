# CDC stream consumer

Issue: [ODP-46](https://github.com/FilipeOliveira94/open-data-platform/issues/46) · Epic: [Streaming CDC](../epics/cdc-streaming.md) · Events and rules: [CDC event schema](cdc-event-schema.md) · Ownership: [ADR-0014](../decisions/0014-batch-vs-streaming-coexistence.md#table-ownership-odp-46-2026-12-07)

One Spark Structured Streaming query reads the four `odp.cdc.olist_synth.*` topics and keeps the current state of each `olist_synth` table in the Iceberg namespace `stream`. It also keeps a change log of every record. It is the [P11-04](../decisions/0028-telemetry-message-broker.md#evidence--validation) Spark–Kafka–Iceberg path, with the same jars (`run_spark_kafka.sh`), and it applies the ODP-45 consumer rules. No batch step writes its tables, and it writes no batch table.

## Commands

```bash
make cdc-up                                   # Kafka, Debezium, the connector
make cdc-stream-rebuild                       # first start, or recovery: new snapshot into empty tables
make cdc-stream ARGS=run                      # stream, 60 s trigger, until stopped
make cdc-stream ARGS="run --max-seconds 600"  # stop between micro-batches after 10 minutes
make cdc-stream ARGS=drain                    # read what is in Kafka now, then exit
make cdc-stream ARGS=status                   # checkpoint, rebuild, rows per table
make cdc-stream-stop                          # docker stop; a batch cut short is replayed
```

`run` and `drain` refuse to start without a finished rebuild and its checkpoint. The container is named `odp-cdc-stream`, so a second consumer fails to start; `cdc-stream-rebuild` refuses while one runs. Output is counts, ids and offsets only, for example `cdc_stream: batch 2: records=14 rows=4 truncates=0 skipped=6`.

## How a micro-batch is applied

The job collects each micro-batch (at most `--max-offsets-per-trigger`, default 10,000 records) to the driver. `open_data_platform.streaming.olist_synth_cdc.plan_batch` plans it with the ODP-45 decoder (`cdc_events.decode`, `check_encoding`):

1. **Checks.** Every record must come from partition 0 and decode against its table contract. Otherwise the batch fails, and so does the query. The error names the topic, partition and offset, never a value. Skipping the record would let the sink drift from the source silently. A failed batch is replayed at the next start, so the cause has to be fixed first.
2. **Truncate.** Records at or below either the table's stored floor or the batch's last `t` are skipped. A `t` above the stored floor deletes every row of its table.
3. **Duplicates.** Per key, the record with the highest `source.sequence` position wins.
4. **Writes,** in this order, each one idempotent:
   - **Change log:** the batch is appended to `olist_synth__changes`, with the snapshot property `odp.cdc.batch = <rebuild_id>:<batch_id>`. A batch whose property is already in the table's snapshots is not appended again.
   - **State tables:** one guarded `MERGE` per table (`lakehouse/merge.py`).
     - A key not in the table is inserted.
     - A stored key is replaced only when the batch's position `(_cdc_commit_lsn, _cdc_lsn)` is higher; equal or lower changes nothing.
     - With a truncate, `WHEN NOT MATCHED BY SOURCE THEN DELETE` removes, in the same commit, every key the batch does not hold.
   - **Floors:** a guarded `MERGE` raises the floors in `olist_synth__floors`. It runs after the table `MERGE`s, so a crash before it replays the truncate, and a crash after it finds the tables done.

   Spark commits the batch in the checkpoint only after all three. A crash anywhere replays the whole batch, and every write above makes that replay a no-op.

Rows reach Spark as data frames and temp views. No row value is in any SQL text (AGENTS.md §8).

## Tables

| Table | Grain | Columns |
| --- | --- | --- |
| `stream.olist_synth__sellers`, `__customers`, `__orders`, `__order_items` | One row per source primary key, deleted keys included | The contract columns, then `_cdc_commit_lsn`, `_cdc_lsn` (the position), `_cdc_op`, `_cdc_deleted`, `_cdc_source_ts` (`source.ts_ms`), `_cdc_applied_at` |
| `stream.olist_synth__changes` | One row per Kafka record, tombstones included | `rebuild_id`, `batch_id`, `topic`, `kafka_partition`, `kafka_offset`, `kafka_ts`, `table_name`, `op`, `commit_lsn`, `lsn`, `key_json`, `row_json` (`after`, for `r`, `c`, `u`), `source_ts`, `ingested_at`. Partitioned by `table_name` and day of `kafka_ts` |
| `stream.olist_synth__floors` | One row per table that saw a truncate | `table_name`, `floor_commit_lsn`, `floor_lsn` |
| `stream.olist_synth__rebuilds` | One row per rebuild | `rebuild_id`, `start_ts`, `started_at`, `finished_at` (null while pending) |

Locations are `s3a://<warehouse>/stream/olist_synth/<table>`, Iceberg format 2, in the same JDBC catalog as the batch tables. Trino sees them as `iceberg.stream.*`.

Readers:

- A **current-state table** holds deleted keys as soft deletes: `_cdc_deleted = true`, the key, the position, and null in every other column. Filter `_cdc_deleted = false`.
- The **change log** holds every rebuild's records. Filter on the current `rebuild_id`: the latest row of `olist_synth__rebuilds` with a `finished_at`. An older rebuild's records sort above the new snapshot's positions, so mixing them gives wrong history.

## Checkpoint

`/opt/odp/work/checkpoints/cdc_olist_synth` on the `odp_lakehouse_work` volume. A scratch namespace `stream_<suffix>` gets `cdc_olist_synth_stream_<suffix>`, and the job refuses a `--checkpoint` that belongs to another namespace. It uses a local file system, as in the P11-04 proof (clean stop, replayed commit, SIGKILL), not S3A, whose rename is not atomic.

| Path | Holds |
| --- | --- |
| `metadata` | The query id |
| `offsets/<N>` | The end offset per topic and partition of batch N, written before the batch runs |
| `commits/<N>` | Written after `foreachBatch` returns: batch N is done |
| `sources/0/` | The starting offsets of the first batch |

A batch with an `offsets` entry and no `commits` entry is replayed at the next start, with the same records and the same batch id.

Deleting the checkpoint loses the stream position. `run` then refuses to start, and the only way back is `make cdc-stream-rebuild`. Kafka options: `failOnDataLoss=true`, so a checkpoint older than the 72-hour retention stops the query instead of skipping events; the starting options are read only by a new checkpoint (rebuild).

## Rebuild

`make cdc-stream-rebuild` (`scripts/cdc_stream_rebuild.sh`) runs these steps in order:

| Step | What it does |
| --- | --- |
| 1. `make cdc-drop` | Removes the connector, its offsets and the slot; the old connector writes nothing more |
| 2. `cdc-stream rebuild-start` | Records a pending rebuild: a new `rebuild_id`, and `start_ts` = now. Drops the four state tables, the floors and the checkpoint. The change log and the rebuild history stay |
| 3. `make cdc-up` | New snapshot: one `r` per current row |
| 4. `cdc-stream rebuild-finish` | Starts a new checkpoint at the first record of each topic with a Kafka timestamp at or after `start_ts` (`startingTimestamp`; a topic with none starts at its end). Drains, then marks the rebuild finished |

The start point is a time, not a snapshot marker field:

- The topics use `CreateTime`, set when Debezium produces the record. Checked live on 2026-12-07: after `cdc-drop`, every `r` of the new snapshot carried a timestamp after a time taken just before `cdc-up`, and the older records were before it.
- Step 1 comes before step 2, so the old connector cannot write after `start_ts`.
- A topic whose table was empty at the snapshot needs no marker.
- The pre-ODP-45 base64-decimal records are all older than `start_ts`, so they are never read.

A failure at any step leaves the rebuild pending. `run` and `drain` refuse to start, and running `make cdc-stream-rebuild` again starts a new rebuild with a new id. A rebuild ends with `drain`; anything the snapshot writes after that is read by the next `run`.

## Pipeline design checklist

| Question | Answer |
| --- | --- |
| Change type | CDC, not a contract `update_pattern`. Each record upserts or soft-deletes one key, guarded by position. Replaying records changes nothing |
| Window and watermark | No window: the checkpoint holds Kafka offsets. Unread records wait in Kafka for 72 hours; past that, `failOnDataLoss` stops the query and a rebuild recovers. Out-of-order or late records: the position guard decides, not arrival |
| Re-run and backfill | A replayed batch is a no-op: guarded `MERGE`s, and the log's batch property. A full rebuild is `make cdc-stream-rebuild`. Proven by the integration test below |
| Deletes | Seen. `d` leaves a soft delete; `t` deletes the table's rows and sets a floor |
| What a run reads | Only new offsets, capped per trigger. A `MERGE` joins the batch's keys with the table (at most the source's size) |
| Reader view | One Iceberg commit per table per batch. A failed batch keeps the previous snapshot. Only a rebuild (an operator action) empties the state tables, between steps 2 and 4 |
| Ownership and concurrency | Only the consumer writes `stream.*` ([ADR-0014](../decisions/0014-batch-vs-streaming-coexistence.md#table-ownership-odp-46-2026-12-07)). One instance, enforced by the container name |
| Trigger | Started by hand. Nothing downstream is triggered |
| Failure | Restarting replays the uncommitted batch. A decode or partition failure stops the query until the cause is fixed |
| Evidence | The live run and the integration test below. The failure drills (duplicates, out-of-order, kill and replay) are [ODP-48](https://github.com/FilipeOliveira94/open-data-platform/issues/48) |

## Personal data

`customers` and `orders.customer_id` are `pii`-classified (synthetic here).

- The state tables hold them like batch Silver does. A soft delete clears every non-key column.
- The change log keeps every record with its `pii` columns, as Bronze keeps raw records. Filipe accepted this on 2026-12-07: the lake is not open to readers.
- There is no erasure path for either.
- Nothing reaches logs, SQL text, Gold or the site.

## Checks

- Unit, in CI:
  - `tests/unit/streaming/test_cdc_stream_plan.py`: the planner against `apply_events`, for every ODP-45 rule case in batches of 1, 2, 3 and all records, and with every batch applied twice. Also failure messages with a planted value, soft deletes, and the log rows.
  - `tests/unit/streaming/test_cdc_stream_job.py`: the write order, a planted value absent from the SQL and present in the data, namespace ownership, and rebuild ids.
  - `tests/unit/lakehouse/test_merge.py`: the guarded `MERGE` builder.
- Integration, needs `make cdc-up` and the lakehouse; not in CI: `uv run --group sources pytest -m integration tests/integration/infrastructure/test_cdc_stream_consumer.py`. It writes the rule cases to scratch topics, consumes them into a scratch namespace in batches of 3, and compares the result with `apply_events`. It then replays the last batch and checks that the tables and the log do not change, and that a second rebuild keeps the first one's log.

## Live run

Run on 2026-12-07 on the worktree's own Compose stack, with the seed fixture: 5 sellers, 2 customers, 2 orders, 2 order items. Spark ran with `local[2]` and a 2 GiB driver.

| Step | Output (`cdc_stream:` lines) |
| --- | --- |
| `make cdc-stream-rebuild` | `batch 0: records=11 rows=11 truncates=0 skipped=0`: one `r` per source row. The 15 records of the earlier seed (4 `t`, 11 `c`) were older than the start time and were not read |
| `run --trigger-seconds 10`, then `make cdc-demo` and a reseed (`olist_synth_cdc seed`) | `batch 1: records=29 rows=11 truncates=4 skipped=10`. The demo's 10 changes and its 4 tombstones were older than the reseed's truncates, so they were skipped; the reload's 11 rows applied |
| `make cdc-demo` again | `batch 2: records=14 rows=4 truncates=0 skipped=6`: 4 soft deletes (one scratch key per table), and the 6 inserts and updates they superseded skipped |
| Sink against source | Live rows equal the PostgreSQL rows for all four tables, keys and values (5, 2, 2, 2); each table also holds 1 soft-deleted scratch key |
| `run --max-seconds 45` with no new data | No batch; stopped between micro-batches |
| One `UPDATE` of an order, then `drain` | `batch 3: records=1 rows=1`, resumed from the checkpoint |
| `status` | Change log of the rebuild: 55 rows, 55 distinct offsets |
| Trino | `SELECT count(*) FROM iceberg.stream.olist_synth__orders WHERE NOT _cdc_deleted` returned 2 |

The integration test passed on the same stack.

## Limitations

- **State growth:** soft-deleted keys are kept forever. Purging them needs the checkpoint past the delete, which nothing bounds yet.
- **No table maintenance:** there is no snapshot expiry or compaction for the stream tables, so each micro-batch adds snapshots and small files.
  - The change log's replay check reads the `odp.cdc.batch` property of its snapshots.
  - An expiry added later must keep the snapshots of the batches a replay can still reach, or replace the check with a key check on `(rebuild_id, topic, kafka_partition, kafka_offset)`.
  - Otherwise a replay appends the batch twice, and `status` reports the repeated offsets.
- **Untested crash points:** a crash between the change-log append, the table `MERGE`s and the floors is covered by the unit tests of the write order and of every write's idempotency, not by a live kill. The kill drills are [ODP-48](https://github.com/FilipeOliveira94/open-data-platform/issues/48).
- **Batch size:** each micro-batch is collected to the driver, which bounds it by `--max-offsets-per-trigger` and the driver memory (2 GiB by default).
- **Running it:** the consumer is not scheduled or supervised. It runs while `make cdc-stream ARGS=run` runs.
- **No exactly-once claim:** end-to-end exactly-once is not claimed. What is shown is that replays and re-sends leave the tables unchanged (ODP-48 tests it under failure, ODP-52 against the source).
