# Telemetry backfill of past days (ODP-199)

Loads past UTC days of BioGuardia telemetry for one seed and scale, through Kafka, the [Bronze stream](telemetry-bronze.md) and [telemetry Silver](telemetry-silver.md) as they are. The live producer cannot: it starts at the current second.

## Command

```bash
make telemetry-backfill FROM=2026-10-31 TO=2026-11-07              # both UTC days included
make telemetry-backfill FROM=2026-11-08 TO=2026-11-14 LABEL=week-2
```

`ODP_BIOGUARDIA_SEED`, `ODP_BIOGUARDIA_SCALE`, `ODP_TELEMETRY_RATE_SCALE` and `ODP_TELEMETRY_BUFFER_HOURS` come from the shell or `.env`. The target starts PostgreSQL, MinIO and Trino and creates the Iceberg catalog. A loader that has them running calls `scripts/telemetry_backfill.sh FROM TO [LABEL]`.

The range is worked in pieces of 7 days. For each piece:

| Stage | What it does |
| --- | --- |
| publish | `telemetry backfill --start D --end D` sends the days to Kafka |
| drain | `telemetry-bronze drain` lands them in Bronze |
| check | Every partition is in Bronze from offset 0 to the broker's end, without gaps (`check --from-start --broker-end`) |
| silver, silver-check | One telemetry Silver run named `LABEL-<last day>`, then its Trino checks |

The script stops at the first failure and names the stage. The same call again resumes there; make it before any other call that starts Kafka's services ([retention](#kafka-retention)). Silver waiting for an open devices check is a failure here. It does not build Gold: run `dbt-build` after it.

Load the devices drops of the period, up to the Type 2 table, before the telemetry. Without a device version a reading has no calibrated value, and a later devices load restates those hours.

## What it sends

The messages of UTC day D are the ones the live producer sends during D when it never stops or lags: same ids, values, duplicates, clock skews and late uploads, in the same order.

- **Send time.** `gateway_time` and the Kafka timestamp are the scheduled send time, the second after the delivery second. Silver's clock window and R2's first landed `kafka_ts` then read a past day like a live one.
- **Late uploads belong to the day they are sent.** An event of D uploaded after midnight comes with D+1. So ranges join without a hole or a repeat, and the last day sent is complete only when the next one is.
- **Once each.** The sequence of each partition is fixed by the seed. A resumed day counts what each partition holds, checks that the newest record is the expected one, and sends the rest. A finished range sends nothing.

It refuses, before sending anything:

- a range with a day that is not over in UTC, or more than 7 days in one `telemetry backfill`;
- topics with messages it did not write, or a day after the live producer has run;
- another seed, scale, rate or buffer than the days already sent;
- a range that does not join the days already sent;
- topics whose retention is shorter than the age of the day.

The state is `telemetry-backfill.json`, next to the producer's checkpoint on the volume `odp_telemetry_state`.

## Kafka retention

Kafka deletes by message timestamp, so with 72 hours it would delete these messages within minutes, and a new Bronze checkpoint would start after them without an error. The script therefore sets, for its own calls:

| Setting | Value | Why |
| --- | --- | --- |
| `ODP_KAFKA_RETENTION_HOURS` | Age of `FROM` plus 30 days | The messages outlive the drain |
| `ODP_KAFKA_SEGMENT_HOURS` | 168 (default 1) | One hour of message time per segment would make thousands of files |

The next `docker compose` call that starts `kafka-init` applies the usual values again, and Kafka deletes the past messages. After a finished call they are in Bronze. After a failed one they may not be: with another `docker compose` or `make` call in between, the drain or its check then fails on the missing offsets, and the range needs fresh volumes. Kafka also deletes above 4 GiB per partition (1 GiB for alerts); a 7-day piece at scale 0.1 is about 0.14 GB in its largest partition. At scale 1 this has not been measured.

## Difference from live data

| Point | Live | Backfilled |
| --- | --- | --- |
| `gateway_time`, `kafka_ts` | The wall clock when sent | The scheduled send time, up to months before `_ingested_at` |
| Producer stops | Gateway records, events skipped, copies re-sent after a crash | None: no gateway record, `_copies` holds only the planted retransmissions |
| Lag | A few seconds, more while catching up | None |
| Bronze and Silver runs | Every 2 minutes and every hour | One drain and one Silver run per 7 days |

A live producer started later resumes from the end of the backfill. It replays the last hours the device buffer allows and records the stop on the gateway topic, like after any other stop. It does not read the backfill's state, so give it the same seed, scale, rate and buffer: `make telemetry-bronze-up` takes them from `.env.example` and `.env`, over the shell's.

## R2

[R2](telemetry-silver.md#what-r2-odp-142-and-odp-102-read) compares day D when the stream started before D and has reached 15:00 UTC of D+1. To have days A to B compared, backfill A-1 to B+1. The BioGuardia history (ODP-187) starts on 1 November 2026 and ends on the last Sunday released when it loads, so its telemetry runs from 31 October to the Monday after that Sunday. The last step can run only after that Monday ends in UTC, 21:00 in Brasília (Filipe, 2026-12-23).

## Pipeline design checklist

| Question | Answer |
| --- | --- |
| Change type | Append-only events keyed by `event_id`, as live |
| Window and missed windows | Whole finished UTC days by scheduled delivery. A missed range is refused at the next call, not skipped |
| Re-run and backfill | Same range: 0 messages, 0 Bronze rows, Silver exits 99. Silver is rebuilt from Bronze. Kafka no longer holds the days, so losing Bronze means a backfill on fresh volumes |
| Deletes | None in the stream |
| What a run reads | Generation and Bronze: the range. Silver: the new rows, plus the hours a devices change restates |
| Reader view | The atomic commits of Bronze and Silver, unchanged |
| Ownership and concurrency | `telemetry_bronze` stays the only Bronze writer. The script refuses while `bioguardia-telemetry` or `telemetry-bronze` runs; a lock file stops a second producer |
| Trigger | By hand or by the ODP-187 loader. It starts nothing downstream |
| Failure state | Publish: part of a day in Kafka, finished by the next call. Drain: whole batches in Bronze, the rest from the checkpoint. Silver: no run recorded. Check: the run is not passed |
| Evidence | Unit tests with a broker cut at random points, and the live check below |

## Live check

`scripts/odp_199_backfill_check.sh drops load compare r2 again live`, on fresh volumes: 29 October to 1 November in two pieces, seed 7, scale 0.1. It kills the producer inside a day and a Silver run after a commit, and compares Bronze and Silver with the simulator per device and day.

Not run yet: it needs R2 (ODP-142) on `main` and the Docker stack. Measured without the stack (seed 7, scale 0.1):

| Measure | Result |
| --- | --- |
| Messages per day | 2.44 to 2.46 million |
| Generation | 58 to 64 s per day in one process, 692 MB of memory |
| 29 October to 1 November against `device_daily_counters` | 9,836 device-days before the last day, 0 differing |

## Limits

- One producer process; the days of a range are sent in order.
- Nothing can be sent before the first day already sent, or to topics that hold live messages. Use fresh volumes for that.
- The state volume, the Kafka volume, the stream checkpoints and the lakehouse go together. With the state or the Kafka volume alone removed, the command refuses the topics; with both removed and Bronze still filled, the script refuses empty topics. `telemetry backfill` alone does not look at Bronze, so on volumes used before run the script.
