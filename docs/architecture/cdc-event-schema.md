# CDC event schema

Issue: [ODP-45](https://github.com/FilipeOliveira94/open-data-platform/issues/45) · Epic: [Streaming CDC](../epics/cdc-streaming.md) · Worker and topics: [Debezium CDC](debezium-cdc.md)

Debezium writes one Kafka record for every committed insert, update, delete and truncate on the four `olist_synth` tables. This page is the contract for any consumer of those topics: the key, the envelope, how each column is encoded, and the rules a consumer applies for order, duplicates, deletes, truncates and replay. The Spark consumer of [ODP-46](https://github.com/FilipeOliveira94/open-data-platform/issues/46) implements the rules; [ODP-48](https://github.com/FilipeOliveira94/open-data-platform/issues/48) tests them under failure. This page states them; it does not claim end-to-end delivery for any sink.

`src/open_data_platform/ingestion/olist_synth_cdc/cdc_events.py` decodes records, checks encodings against the table contracts and holds a reference model of the rules (`apply_events`). Its unit tests are the executable form of this page.

## Demo

```bash
make cdc-up     # PostgreSQL, Kafka, Debezium, the olist-synth connector
make cdc-demo   # scratch insert, update and delete, checked on each topic
```

`make cdc-demo` (`scripts/cdc_demo.py`) commits a scratch seller, customer, order and order item whose keys carry a new UUID, updates the order and the item, deletes all four rows, then reads each topic from where it ended before the demo. It checks the ops of each key, the column encodings against the contracts, one partition per topic, and that the consumer rules leave no demo row. It prints ops and column names only, never a value or a key, and exits 1 on a failed check. It can be run any number of times; it deletes its rows even when a check fails. Do not run it while the olist-synth extract DAGs run: a window that closes during the demo could catch a scratch row.

Output of a run on 2026-12-06:

```text
odp.cdc.olist_synth.sellers
  ops:    c d tombstone
  after:  seller_id, seller_zip_code_prefix, seller_city, seller_state, updated_at
odp.cdc.olist_synth.customers
  ops:    c d tombstone
  after:  customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state, updated_at
odp.cdc.olist_synth.orders
  ops:    c u d tombstone
  after:  order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date, updated_at
odp.cdc.olist_synth.order_items
  ops:    c u d tombstone
  after:  order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value, updated_at
events read: 14; demo rows left after the consumer rules: 0
cdc-demo: OK
```

## Records

| Topic | Key | Partitions |
| --- | --- | --- |
| `odp.cdc.olist_synth.sellers` | `{"seller_id"}` | 1 |
| `odp.cdc.olist_synth.customers` | `{"customer_id"}` | 1 |
| `odp.cdc.olist_synth.orders` | `{"order_id"}` | 1 |
| `odp.cdc.olist_synth.order_items` | `{"order_id", "order_item_id"}` | 1 |

Key and value are JSON without embedded schemas. The key is the primary key as a JSON object. The value is the Debezium envelope:

| Field | Holds |
| --- | --- |
| `op` | `r` snapshot read, `c` insert, `u` update, `d` delete, `t` truncate |
| `before` | `null` on `r`, `c`, `u` and `t`. On `d`, the old row: only the key columns hold the old values (see "Replica identity") |
| `after` | The new row on `r`, `c` and `u`; `null` on `d` and `t` |
| `source.sequence` | `[lastCommitLsn, lsn]` as a JSON string of two strings. The stream position; see "Order" |
| `source.lsn` | The change's own LSN. Not ordered along the topic; do not order or deduplicate on it |
| `source.txId` | The PostgreSQL transaction id |
| `source.snapshot` | Not `false` on `r` events (seen: `first_in_data_collection`, `true`, `last_in_data_collection`); `false` on streamed events |
| `source.ts_ms`, `ts_ms` | When the change was made at the source, and when Debezium processed it (epoch milliseconds) |
| `source.schema`, `source.table` | `olist_synth` and the table |

| Record | Key | Value |
| --- | --- | --- |
| `r`, `c`, `u` | Primary key | Envelope with `after` |
| `d` | Primary key | Envelope with `before` |
| Tombstone, after each `d` | Primary key | `null` |
| `t` | `null` | Envelope, no row; one per table named in the `TRUNCATE` |

## Columns

Each `after` holds every column of the table, in this order. `nullable` is the contract's.

| Contract type | PostgreSQL | JSON | Example |
| --- | --- | --- | --- |
| `string` | `text` | string | `"SP"` |
| `integer` | `integer` | number | `1000` |
| `decimal` (12, 2) | `numeric(12,2)` | string with exactly the column's scale (`decimal.handling.mode=string`) | `"12.34"` |
| `timestamp` | `timestamptz` | ISO-8601 string in UTC with up to microseconds (`io.debezium.time.ZonedTimestamp`) | `"2026-12-06T10:00:00.123456Z"` |

Debezium's default for `numeric`, `decimal.handling.mode=precise`, writes base64 bytes without the scale when the JSON has no schema, so no consumer could read the amounts. Records written before ODP-45 changed the setting hold that form until retention removes them. `make cdc-drop` and `make cdc-up` re-send every row in the new form, and a consumer rebuilt from that snapshot's first `r` event (see "Replay") never reads the old ones.

### `sellers`

| Column | PostgreSQL | Contract |
| --- | --- | --- |
| `seller_id` | `text`, key | `string` |
| `seller_zip_code_prefix` | `integer` | `integer` |
| `seller_city` | `text` | `string` |
| `seller_state` | `text` | `string` |
| `updated_at` | `timestamptz` | `timestamp` |

### `customers`

| Column | PostgreSQL | Contract |
| --- | --- | --- |
| `customer_id` | `text`, key | `string` |
| `customer_unique_id` | `text` | `string` |
| `customer_zip_code_prefix` | `integer` | `integer` |
| `customer_city` | `text` | `string` |
| `customer_state` | `text` | `string` |
| `updated_at` | `timestamptz` | `timestamp` |

### `orders`

| Column | PostgreSQL | Contract |
| --- | --- | --- |
| `order_id` | `text`, key | `string` |
| `customer_id` | `text` | `string` |
| `order_status` | `text` | `string` |
| `order_purchase_timestamp` | `timestamptz` | `timestamp` |
| `order_approved_at` | `timestamptz`, nullable | `timestamp` |
| `order_delivered_carrier_date` | `timestamptz`, nullable | `timestamp` |
| `order_delivered_customer_date` | `timestamptz`, nullable | `timestamp` |
| `order_estimated_delivery_date` | `timestamptz` | `timestamp` |
| `updated_at` | `timestamptz` | `timestamp` |

### `order_items`

| Column | PostgreSQL | Contract |
| --- | --- | --- |
| `order_id` | `text`, key | `string` |
| `order_item_id` | `integer`, key | `integer` |
| `product_id` | `text` | `string` |
| `seller_id` | `text` | `string` |
| `shipping_limit_date` | `timestamptz` | `timestamp` |
| `price` | `numeric(12,2)` | `decimal` |
| `freight_value` | `numeric(12,2)` | `decimal` |
| `updated_at` | `timestamptz` | `timestamp` |

`tests/unit/infrastructure/test_cdc_event_schema_doc.py` fails when these tables differ from the contracts in `config/contracts/olist_synth_cdc/` or from `schema.sql`. `customers` and `orders.customer_id` carry `pii`-classified fields (synthetic here); a consumer handles them as the contracts classify them.

### Replica identity

The tables keep `REPLICA IDENTITY DEFAULT`. PostgreSQL then logs only the old key, so `before` is `null` on `u` and, on `d`, holds the old key with Debezium placeholders in the other columns (seen live: no column was `null`). A consumer reads the deleted row's key from the record key or from the key columns of `before`, never another `before` column. Full old rows would need `REPLICA IDENTITY FULL`, which logs every column of every changed row; no consumer here needs them.

## Consumer rules

These rules are the contract ODP-46 implements ([CDC stream consumer](cdc-stream-consumer.md)) and ODP-48 proves under failure. `apply_events` is their reference model.

### Order

- One partition per table, so the topic's offset order is the source's commit order for that table, `t` events (null key) included. `kafka-init` creates every table topic with one partition; a change to that breaks this rule.
- Order and compare events by `source.sequence`, read as two integers with a `null` `lastCommitLsn` read as -1. That position increases along each topic.
- Not by `source.lsn`. Seen live on 2026-12-06: transaction T1 updated seller A, T2 updated seller B and committed, then T1 committed. The topic held B's update, then A's, and A's LSN was lower than B's (`test_interleaved_transactions_order_by_sequence_not_lsn`).
- Snapshot `r` events carry a `null` `lastCommitLsn` and the snapshot's LSN, so they sort before every streamed change. A change that a transaction wrote before the snapshot point and committed after it is streamed with a lower LSN than the snapshot row, and still applies (`test_streamed_change_after_snapshot_applies_even_with_lower_lsn`). That case was not reproduced live; what was seen on 2026-12-06 is that the first streamed events after a new snapshot carry a non-null `lastCommitLsn`.
- No order holds across tables. An `order_items` row can arrive before its `orders` row; a consumer that joins tables does so on its own schedule, not per event.

### Duplicates

At least once (see [Debezium CDC](debezium-cdc.md#delivery-semantics-up-to-kafka)): after a worker crash, Connect sends again every event after its last offset commit (at most 10 s of events), or the whole snapshot when the crash came before the first commit. The re-sent events are a suffix of the stream with the same positions. Seen live on 2026-12-06: a `docker kill` of the worker within the 10 s after an insert and an update re-sent both events at new offsets with the same `source.sequence`. That run was a one-off probe; the repeatable test of it is ODP-48's.

Rule: per key, apply an event only when its position is above the last position applied for that key. Equal or lower is a duplicate and is skipped. A consumer keeps that position per key, deleted keys included, so a re-sent `c` cannot bring back a row a later `d` removed. A deleted key's position is needed only while a re-send can still reach it, that is, until the consumer's checkpoint is past the delete. ODP-46's sink keeps it as a soft-delete row holding only the key, the position and `_cdc_deleted = true`. That state is not bounded yet; the [CDC stream consumer](cdc-stream-consumer.md#limitations) lists it.

### Deletes

A `d` removes the key's row. The tombstone that follows has the same key and a `null` value; it exists for log compaction and carries nothing for these consumers, which skip it.

### Truncate

A `TRUNCATE` of the source tables (the seed, `olist_synth_cdc seed`, truncates all four and reloads the fixture in one transaction) sends one `t` event to each table's topic, with a `null` key. The connector publishes it (`skipped.operations=none`); Debezium's default skips it, and a reseed would then leave rows in a sink that the source no longer has.

Rule: a `t` deletes every row of its table and sets a floor at its position. Any later record of that table at or below the floor is a re-send from before the truncate and is skipped; without the floor, a re-sent `c` from before the truncate would bring its row back. The rows the reload inserts follow as `c` events above the floor.

Seen live on 2026-12-06: after a reseed, each topic held one `t` followed by one `c` per fixture row, and the rules applied to the whole retained history of each topic ended at the source's key set (`test_reseed_publishes_truncate_then_the_fixture`). The same history with the `t` events left out kept 7 `sellers` rows against 5 in the source: the scratch rows of two test runs, which only a truncate removed.

### Replay

- The table topics are time-retained, 72 hours (`ODP_KAFKA_RETENTION_HOURS`), `cleanup.policy=delete`, not compacted. `retention.bytes` also caps each topic at 1 GiB, so a burst of changes can shorten the window below 72 hours. Compaction would keep only each key's latest record and drop the intermediate versions that SCD Type 2 history ([ODP-50](https://github.com/FilipeOliveira94/open-data-platform/issues/50)) builds from.
- A consumer within 72 hours replays from its checkpoint; the duplicate rule makes the replay idempotent.
- A consumer more than 72 hours behind, a new consumer, or one after a slot was invalidated, starts from a new snapshot: `make cdc-drop`, `make cdc-up`. The snapshot re-sends every current row as `r` with a new, `null`-commit position, which sorts below positions the consumer already applied. So a new snapshot is an operator action that comes with a rebuild: the consumer drops its tables and checkpoint and loads the snapshot from its first `r` event. ODP-46 finds that point by time, not by marker field: `make cdc-stream-rebuild` drops the connector, records the time, then takes the snapshot. The consumer starts each topic at the first record whose Kafka timestamp (`CreateTime`, set when Debezium produces it) is at or after that time ([rebuild](cdc-stream-consumer.md#rebuild)). An `r` event never deletes a row, so a consumer that kept its old state would keep rows deleted while the slot was gone. The old records stay in the topic until retention removes them, and their positions sort above the new `r` events, so a consumer that read the topic from its start would let them win.

## Checks

- Unit, in CI: `tests/unit/ingestion/test_olist_synth_cdc_events.py` (decoding, encodings, the rules, a planted value absent from errors and the demo summary), `tests/unit/infrastructure/test_debezium_compose.py` (connector settings, one partition and time retention per table topic), `tests/unit/infrastructure/test_cdc_event_schema_doc.py`.
- Integration, needs `make cdc-up`, not in CI: `uv run --group sources pytest -m integration tests/integration/infrastructure/test_cdc_event_schema.py`. It checks the encodings of a live `order_items` row, the interleaved-transaction order, and a reseed. The reseed truncates the source tables and reloads the fixture: run it only on a stack whose source holds the fixture.
- Live: `make cdc-demo`.
