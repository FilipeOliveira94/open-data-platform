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

Run on 2026-12-24, 01:49 to 04:14 UTC: Compose project on fresh volumes, native Linux, 16 cores, 30 GB of memory, Spark at its default 2 GB heap, other projects running. All steps passed. The steps call `scripts/telemetry_backfill.sh`. `make telemetry-backfill` ran later that day with the unfinished day: it started the services, ensured the catalog and refused the day. After the run, the checks for a missing result were made stricter; the ones that need no reload then passed on the same volumes. The check of the killed stage and the one for the new gateway record have run only against this run's logs and stubs.

| Step | Result |
| --- | --- |
| Producer killed on 30 October | 649,413 messages of the day were in Kafka; the next call sent the other 1,824,406 |
| Silver killed after its readings commit | No run recorded; the next call sent nothing and finished it |
| Against the simulator, 29 October to 1 November | 20,459 groups of device, day, stream and reason: 0 differing. 9,797,675 events and 9,676 extra copies, all planted |
| Against `device_daily_counters` | 9,836 device-days before the last day: 0 differing |
| Planted skews | 135 events `clock_ahead` and 135 `clock_behind`; the 2 planted devices and no other |
| ODP-99 reference | 0 differing rows on the six Silver tables |
| R2 on 30 and 31 October | Both days `compared`: 99 and 835 missing events, all dropped by the devices, 0 unexplained. The findings equal the planted lists, the simulator and Bronze. Neither day holds skipped events, since no gateway stop is sent, and 30 October has no chattering device. 1 November was `open` here and `compared` once 2 November was loaded: 942 missing, 942 dropped, 0 unexplained. 2 to 8 November had telemetry but no drops, so R2 gives them `no_counters` |
| Same range and R2 build again | 0 messages; Silver, Bronze and R2 with the same rows and checksums |
| 2 to 8 November, one piece of 7 days | Passed at 2 GB: 175 hours, 422 s of Silver, 3.4 GB container peak (a sample every 15 s), load average 4 to 10 |
| All 11 days against the simulator and the counters | 56,216 groups and 32,825 device-days: 0 differing |
| Live producer started after it | One gateway record of the stop. Bronze complete across the switch, the Silver checks pass, the October days in R2 as before. Kafka deletes the past days from then on |

A first run on 2026-12-23, before [ODP-207](telemetry-silver.md#memory-and-event-hours-odp-207), ran out of memory in Silver on the same 7-day piece at 2 GB. With 4 GB, and for a 4-day piece at 2 GB, it passed; its 15 days (76,650 groups, 45,949 device-days) had 0 differences. That run had no R2.

Measured per backfilled day (seed 7, scale 0.1). The estimate is for 31 October to 4 January, the range first planned; multiply by the days of the real one:

| Measure | Result | 66 days (estimate) |
| --- | --- | --- |
| Messages | 2.44 to 2.47 million | 161 million |
| Publish | 87 to 153 s; the slowest two days ran beside other projects' jobs, load average 20 to 29 | 2.1 h |
| Whole script, one piece of 7 days | 3.8 min | 4.2 h |
| Bronze | 117 MB | 8 GB |
| Silver | 84 MB | 6 GB |
| Kafka, until its retention is reset | 112 MB | 7.5 GB |

During the 7-day piece, free disk fell by 9.8 GB below its value at the start; 2.2 GB of it stayed used.

## Limits

- One producer process; the days of a range are sent in order.
- A piece of 7 days needs about 10 GB of free disk while it runs, mostly the temporary files of Silver ([its limits](telemetry-silver.md#limits)). After a failed silver stage, a smaller piece does not make the retry smaller: it reads everything since the last recorded run.
- Nothing can be sent before the first day already sent, or to topics that hold live messages. Use fresh volumes for that.
- The state volume, the Kafka volume, the stream checkpoints and the lakehouse go together. With the state or the Kafka volume alone removed, the command refuses the topics; with both removed and Bronze still filled, the script refuses empty topics. `telemetry backfill` alone does not look at Bronze, so on volumes used before run the script.
