# Log of the telemetry-bronze service

[ODP-220](https://github.com/FilipeOliveira94/open-data-platform/issues/220), epic [`observability`](../epics/observability.md). Code: `src/open_data_platform/streaming/service_log.py`.

The log of the Compose service [`telemetry-bronze`](telemetry-bronze.md) is kept in MinIO for 30 days, so it can be read when the container is gone. `pipeline-oncall-agent` reads it, with its [read-only account](oncall-access.md) (ODP-218).

## Where

| Setting | Default | Meaning |
| --- | --- | --- |
| `ODP_SERVICE_LOG_BUCKET` | `odp-service-logs` | The bucket. It holds nothing else, so a reader needs `ListBucket` and `GetObject` on this one bucket. The service creates it |

```text
telemetry-bronze/<service start, UTC>/<hour, UTC>.log
telemetry-bronze/2026-12-27T12:00:00Z/2026-12-27T13Z.log
```

- The service start is the `run_id` of the [failure line](failure-log.md). Every start has its own folder, a restart by Docker included.
- Only the service (`run`) is logged. `make telemetry-bronze ARGS=…` (`status`, `check`, `drain`) prints to the terminal, as before.

## What a reader can rely on

**Lines.** Each line is `<UTC time>Z <text>`, for example `2026-12-27T13:05:09.120Z event=step_failed run_id=…`. The time is when the line was read. Lines of the service's two output streams are in the order they were read. When the clock is set back, a line can have an earlier time than the hour of its file.

**Objects.** While uploads work, an object is about a minute behind at most. It is replaced as a whole while its hour is open, so a reader never sees half of one, and it only grows. After a failed upload, an earlier hour can still appear or grow, at a later try or at the next start of the service.

**Is the log of a start complete?** Yes when its last object ends with one of these lines. The hours of a start are uploaded in order, so nothing before that line is missing from the bucket. The exception is a start that waited about 30 days for its upload: its older hours can be deleted ("The 30 days" below), and only the log of the next start says so.

| Last line | Meaning |
| --- | --- |
| `service_log: ended with status 0` | The service ended by itself, without a failure |
| `service_log: ended with status N` | It failed. The `event=step_failed` line is shortly before, in the same object or the one before it. There is none when the service's Python process was killed |
| `service_log: stopped` | `docker stop`. No failure line |
| None of them | It still runs, was killed, or waits for its upload. The bucket cannot say which |

**What is missing.** The log says how much:

| Line | Meaning |
| --- | --- |
| `service_log: N Kafka seek messages left out since <time>` | Always left out: `INFO SubscriptionState` and `INFO KafkaConsumer` lines that say `Seeking to …` or `Resetting offset for partition …`. Kafka logs several per 500 rows, 95% of the log of a large catch-up. The count comes in the next hour's file and at the end |
| `service_log: N Spark task messages left out since <time>` | Always left out: every `INFO` line of `TaskSetManager`, `ShuffleBlockFetcherIterator`, `Executor` and `DataWritingSparkTask`, 95% of the log of a trigger ([ODP-236](https://github.com/FilipeOliveira94/open-data-platform/issues/236)). So the log does not say when a task started or ended, nor the Java version and the jars that `Executor` lists at the start. Only the first line of such a message goes: the rest of one with several lines stays. The count comes at the same times |
| `service_log: N lines not kept from <time> to <time>` | There was no room ("When something goes wrong" below) |
| `… [cut: N bytes]` | The end of a line longer than 64 KB |
| `service_log: upload does not work: …`, `… works again` | The time of a problem with the bucket. Each is written once, not for every try |
| `service_log: the output did not end with the service: its rest is not kept` | A process the service left behind still had its output open. No count is possible |

Three cases leave no count: SIGKILL, a power loss, and a service that ends while the volume still refuses every write. In the last one only `docker logs` says so.

**A task that failed** is still there: Spark writes `ERROR Executor: Exception in task …` with the stack trace for each one, then `WARN TaskSetManager: Lost task …`. Lost shuffle files give `ERROR ShuffleBlockFetcherIterator` and `Lost task … FetchFailed`. When several tasks fail in the same way, Spark writes the later `Lost task … [duplicate N]` lines at `INFO`, so those are left out.

`docker logs` still has every line, unmasked, until the container is removed.

## What is masked

Before a line is written anywhere but `docker logs`:

| Found | Written |
| --- | --- |
| The value of a secret variable of the service, 8 characters or more, also JSON-escaped or URL-encoded | `[NAME_OF_THE_VARIABLE]` |
| What follows a name such as `password=`, `secret_key:`, `token=`, `access.key=` | `[secret]` |
| A CPF. Any other number of 11 digits looks the same | `[cpf]` |
| An e-mail address | `[email]` |

Not masked: a secret under 8 characters printed without its name, and any other value of a row. Spark can quote row values in its errors. Who may read them is [decision 7 of the epic](../epics/observability.md#decisions).

## When something goes wrong

The log never stops the stream. The lines are first written to the checkpoint volume, under `/opt/odp/checkpoints/service-logs/telemetry-bronze/`, and a separate thread uploads them.

| Event | The service | The log |
| --- | --- | --- |
| The upload fails | Goes on | Waits on the volume. Tried again every 60 seconds and at the next start, also when the container was removed |
| The upload hangs | Goes on. When it ends, it waits for the upload for 5 seconds after `docker stop` and 10 seconds after a failure | The same |
| 200 MB of logs wait on the volume, or it has less than 1 GB free | Goes on. The log gives way to the checkpoints | New lines are not kept, but counted. The failure line, the counts and the end line are still written |
| The volume refuses a write | Goes on | The same, once a write works again |

A file on the volume is deleted after its last upload. The logs of the last starts wait in the same place when the service does not start again.

## The 30 days

The service sets a lifecycle rule on the bucket at every start, for the keys under `telemetry-bronze/`. It replaces any other lifecycle rule of the bucket. MinIO deletes an object after the first midnight UTC that comes 30 days after its last upload.

The days count from the upload. A file that waited on the volume for more than 30 days is deleted at the next start and not uploaded, and that start's log says so. So a text can exist for up to about 60 days when its upload was late, and a file stays on the volume as long as the service never starts.

## Size

With the telemetry simulator at scale 1, before and after Spark's messages about tasks were left out (ODP-236). Measured on the local stack on 2026-12-27, in one start on new volumes. "Before" is `docker logs` without Kafka's seek messages. The first row is from an ODP-220 log; its "After" is computed with the new filter.

| Log of | Before | After |
| --- | --- | --- |
| A start without new data | about 630 lines, 80 KB | about 575 lines, 70 KB |
| A start on new volumes, up to its first trigger | 22,210 lines, 3.2 MB | 2,514 lines, 275 KB |
| A later trigger (every 2 minutes), about 34,000 new rows | 5,937 lines, 872 KB | 301 lines, 40 KB |
| The same with a new alert | 8,983 lines, 1.3 MB | 543 lines, 66 KB |

Estimated from the later triggers: 1.2 MB an hour without alerts and 2 MB with one in every trigger. After 30 days without a break, that is 0.9 to 1.4 GB in the bucket. Before, it was 26 to 39 MB an hour and 19 to 28 GB.

New lines are no longer kept when 200 MB wait. That takes, also estimated:

| Uploads fail while | Time to 200 MB |
| --- | --- |
| The service goes on with new data, for example when only the log's bucket is refused | About 4 to 7 days |
| The service fails and starts again every minute, at up to 170 KB per start (measured before ODP-236, so an upper bound) | At least 20 hours |

## Checks

`scripts/odp_236_task_lines_check.sh` compares `docker logs` with the bucket for one start with the simulator running, whose last trigger has a task that fails. It passed on 2026-12-27. Of 39,056 lines, 4,159 were kept, and the two counts in the log give the rest: 33,782 task messages and 1,115 seek messages. Spark could not write its shuffle files, and all 5 failed tasks are in the bucket, with their errors and stack traces and the failure line.

`tests/unit/streaming/test_service_log.py` covers the masking, the keys, the upload and each row of "When something goes wrong".

`scripts/odp_220_service_log_check.sh` is the live check, on its own Compose project. It passed on 2026-12-27:

| Step | What was observed |
| --- | --- |
| `gone` | Spark was killed and the container removed: the failure line and the end line are in the bucket. `docker stop` took 1 second, with exit status 143 |
| `down` | The same with MinIO stopped: the failure line waited on the volume, and the next start uploaded it |
| `values` | A made-up CPF, e-mail and password were in `docker logs`, and only their masks in the bucket |
| `stream` | The queries went on with a bucket name MinIO refuses, and with no room for the log |
| `keep` | MinIO reports 30 to 31 days for a real log, and deleted an object under the same rule with a past date. The file changed with the hour |
