# Telemetry backfill of past days (ODP-199)

Loads past UTC days of BioGuardia telemetry for one seed and scale, through Kafka, the [Bronze stream](telemetry-bronze.md) and [telemetry Silver](telemetry-silver.md) as they are. The live producer cannot: it starts at the current second.

## Command

```bash
make telemetry-backfill FROM=2026-10-31 TO=2026-11-07              # both UTC days included
make telemetry-backfill FROM=2026-11-08 TO=2026-11-14 LABEL=week-2
```

`ODP_BIOGUARDIA_SEED`, `ODP_BIOGUARDIA_SCALE`, `ODP_TELEMETRY_RATE_SCALE` and `ODP_TELEMETRY_BUFFER_HOURS` come from the shell or `.env`. The target starts PostgreSQL, MinIO and Trino and creates the Iceberg catalog. A loader that has them running calls `scripts/telemetry_backfill.sh FROM TO [LABEL]`.

The range is worked in pieces of 7 days (`ODP_BACKFILL_PIECE_DAYS`, 1 to 7). For each piece:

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

The next `docker compose` call that starts `kafka-init` applies the usual values again, and Kafka deletes the past messages. After a finished call they are in Bronze. After a failed one they may not be: with another `docker compose` or `make` call in between, the drain or its check then fails on the missing offsets, and the range needs fresh volumes. Kafka also deletes above 4 GiB per partition (1 GiB for alerts); a 7-day piece at scale 0.1 is about 0.12 GB in its largest partition. At scale 1 this has not been measured.

## Difference from live data

| Point | Live | Backfilled |
| --- | --- | --- |
| `gateway_time`, `kafka_ts` | The wall clock when sent | The scheduled send time, up to months before `_ingested_at` |
| Producer stops | Gateway records, events skipped, copies re-sent after a crash | None: no gateway record, `_copies` holds only the planted retransmissions |
| Lag | A few seconds, more while catching up | None |
| Bronze and Silver runs | Every 2 minutes and every hour | One drain and one Silver run per piece of 7 days |

A live producer started later resumes from the end of the backfill. It replays the last hours the device buffer allows and records the stop on the gateway topic, like after any other stop. It does not read the backfill's state, so give it the same seed, scale, rate and buffer: `make telemetry-bronze-up` takes them from `.env.example` and `.env`, over the shell's.

## R2

[R2](telemetry-silver.md#what-r2-odp-142-and-odp-102-read) compares day D when the stream started before D and has reached 15:00 UTC of D+1. To have days A to B compared, backfill A-1 to B+1. The BioGuardia history (ODP-187) starts on 1 November 2026 and ends on the last Sunday released when it loads, so its telemetry runs from 31 October to the Monday after that Sunday. The last step can run only after that Monday ends in UTC, 21:00 in Brasília (Filipe, 2026-12-23).

## Pipeline design checklist

| Question | Answer |
| --- | --- |
| Change type | Append-only events keyed by `event_id`, as live |
| Window and missed windows | Whole finished UTC days by scheduled delivery. A missed range is refused at the next call, not skipped |
| Re-run and backfill | Same range: 0 messages, 0 Bronze rows, Silver finds its label recorded (or exits 99 under another label). Silver is rebuilt from Bronze. Kafka no longer holds the days, so losing Bronze means a backfill on fresh volumes |
| Deletes | None in the stream |
| What a run reads | Generation and Bronze: the range. Silver: the new rows, plus the hours a devices change restates |
| Reader view | The atomic commits of Bronze and Silver, unchanged |
| Ownership and concurrency | `telemetry_bronze` stays the only Bronze writer. The script refuses while `bioguardia-telemetry` or `telemetry-bronze` runs; a lock file stops a second producer |
| Trigger | By hand or by the ODP-187 loader. It starts nothing downstream |
| Failure state | Publish: part of a day in Kafka, finished by the next call. Drain: whole batches in Bronze, the rest from the checkpoint. Silver: no run recorded. Check: the run is not passed |
| Evidence | Unit tests with a broker cut at random points, and the live check below |

## Live check

`scripts/odp_199_backfill_check.sh drops load compare r2 again week live`, on fresh volumes: 29 October to 1 November in two pieces, seed 7, scale 0.1. It kills the producer inside a day and a Silver run after a commit, and compares Bronze and Silver with the simulator per device and day.

First run on 2026-12-23, without the `r2` step, which needs ODP-142 on `main` (own Compose project on fresh volumes, 16 cores, 30 GB of memory, other containers running):

| Step | Result |
| --- | --- |
| Producer killed on 30 October | 583,768 messages of the day were in Kafka; the next call sent the other 1,890,051 |
| Silver killed after its readings commit | No run recorded; the next call sent nothing and finished it |
| Against the simulator | 20,459 groups of device, day, stream and reason: 0 differing. 9,797,675 events and 9,676 extra copies, all planted |
| Against `device_daily_counters` | 9,836 device-days before the last day: 0 differing |
| Planted skews | 135 events `clock_ahead` and 135 `clock_behind`; the 2 planted devices and no other |
| ODP-99 reference | 0 differing rows on the six Silver tables |
| Same range again | 0 messages; Bronze and Silver with the same rows and checksums; 316 s |
| 2 to 8 November, one piece of 7 days | Silver failed out of memory at 2 GB, the cause that [ODP-207](telemetry-silver.md#memory-and-event-hours-odp-207) fixed; the same call with 4 GB finished it (446 s) |
| 9 to 12 November, one piece of 4 days | Passed at 2 GB: 111 hours, 280 s of Silver, 3.4 GB container peak |
| All 15 days against the simulator and the counters | 76,650 groups and 45,949 device-days: 0 differing |
| Live producer started after it | One gateway record of the stop; Bronze drained across the switch, 0 problems. Kafka had deleted the past days by then |

Measured per backfilled day (seed 7, scale 0.1):

| Measure | Result | 66 days (estimate) |
| --- | --- | --- |
| Messages | 2.44 to 2.47 million | 161 million |
| Publish | 96 to 123 s | 1.9 h |
| Whole script, pieces of 4 days | 4.2 min | 4.6 h |
| Bronze | 118 MB | 8 GB |
| Silver | 84 MB | 6 GB |
| Kafka, until its retention is reset | 113 MB | 7.5 GB |

During the 4-day and 7-day runs, free disk fell by up to 8 GB below its value at the start, and part of it came back at the end.

## Limits

- One producer process; the days of a range are sent in order.
- A piece of 7 days needs about 8 GB of free disk while it runs, mostly the temporary files of Silver ([its limits](telemetry-silver.md#limits)). After a failed silver stage, a smaller piece does not make the retry smaller: it reads everything since the last recorded run.
- Nothing can be sent before the first day already sent, or to topics that hold live messages. Use fresh volumes for that.
- The state volume, the Kafka volume, the stream checkpoints and the lakehouse go together. With the state or the Kafka volume alone removed, the command refuses the topics; with both removed and Bronze still filled, the script refuses empty topics. `telemetry backfill` alone does not look at Bronze, so on volumes used before run the script.
