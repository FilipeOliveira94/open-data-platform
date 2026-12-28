# Stream stopped or behind Kafka's retention

Id: `stream-stopped-or-behind`

Error types: `stream_stale`, `kafka_data_loss`, `kafka_error`

The service `telemetry-bronze` reads the telemetry topics from Kafka and writes Bronze, day and night, outside Airflow. It keeps its place in a checkpoint. Kafka deletes messages after 72 hours (`ODP_KAFKA_RETENTION_HOURS`), or earlier when a partition reaches its limit in bytes. A shorter stop loses nothing, as long as no partition reached that limit. The offsets under `Confirm` show it.

## Symptoms

| `error_type` | Where | Meaning |
| --- | --- | --- |
| `stream_stale` | `landing_report` of `telemetry_bronze_hourly`, no retry | No progress or no new data for 15 minutes. The message names the topics and the minutes |
| `kafka_data_loss` | `telemetry-bronze` | Kafka deleted messages before they were read: `data loss on <topic> partition <n>` |
| `kafka_error` | `telemetry-bronze` | Another Kafka failure, such as a topic that does not exist |

- The hourly Silver and watershed DAGs do not start. They wait for the report.
- With a cause that stays, Docker restarts the service again and again, with one failure line per start.

`kafka_unavailable` is [service-unavailable](service-unavailable.md).

## Confirm

1. The state of the service, of Kafka and of the producer (`bioguardia-telemetry`):

   ```bash
   docker compose --profile streaming --profile telemetry ps --all --format 'table {{.Service}}\t{{.Status}}'
   ```

2. Why it stopped, from its log in MinIO. This works when the container is gone. `stopped` means that somebody stopped it:

   ```bash
   docker compose exec -T minio sh -c 'MC_HOST_odp="http://$MINIO_ROOT_USER:$MINIO_ROOT_PASSWORD@localhost:9000" \
     mc find odp/odp-service-logs/telemetry-bronze --newer-than 3d --exec "mc cat {}"' \
     | grep -E 'Z (event=step_failed|service_log: (ended|stopped|upload))' | tail -n 20
   ```

3. How far it came. This is what the last hourly reports saw. `lag` is not measured while the service is down:

   ```bash
   docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<'SQL'
   SELECT dataset, kafka_partition, committed_end, lag, progress_at FROM lakehouse_state.telemetry_offsets
   WHERE observed_at = (SELECT max(observed_at) FROM lakehouse_state.telemetry_offsets) ORDER BY 1, 2;
   SQL
   ```

4. What Kafka still has: the first and the next offset of each partition, as `topic:partition:offset`:

   ```bash
   for time in earliest latest; do
     echo "$time"
     docker compose --profile streaming exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
       --bootstrap-server kafka:9092 --topic 'bioguardia[.]telemetry[.].*' --time "$time"
   done
   ```

| What you see | Meaning |
| --- | --- |
| `committed_end` at or above `earliest` for every partition | Nothing is lost. The stream can go on |
| `committed_end` below `earliest` for one | Kafka deleted what is between them |
| The service runs, `latest` grows, and `progress_at` is old | The service hangs |
| The service runs, and `latest` does not grow | The producer sends nothing. The stream is not the problem |

## Next step

**Nothing is lost.** Start it. It goes on from its checkpoint, and starts Kafka and the producer too. (stack names)

```bash
make telemetry-bronze-up
```

This also creates a topic that is missing, which is the usual cause of `kafka_error`. If the error comes back, take its line to the owner of the platform.

**The service hangs.** Restart it. A batch that was cut short is read again:

```bash
docker compose --profile streaming --profile telemetry restart telemetry-bronze
```

**Kafka deleted messages.** They cannot be read again. Accept the gap once, and write down its size:

1. Stop the service, so that it does not restart in between:

   ```bash
   make telemetry-bronze-stop
   ```

2. Read on from the first message that Kafka still has (stack names):

   ```bash
   make telemetry-bronze ARGS="drain --allow-data-loss"
   ```

3. Print the missing ranges of offsets. The command ends with an error when it finds one, which is expected here. Keep the output. (stack names)

   ```bash
   make telemetry-bronze ARGS=check
   ```

4. Start the service with `make telemetry-bronze-up`, as above.

**The producer sends nothing.** Ask its owner. The stream needs no change.

Then, two minutes or more after the start, run the report again instead of waiting for the next hour:

```bash
docker compose --profile orchestration exec -T airflow-scheduler airflow dags trigger telemetry_bronze_hourly
```

## Do not

- Do not delete the checkpoint (`/opt/odp/checkpoints`, the volume `odp_stream_checkpoints`). The stream would read all of Kafka again, and Bronze would hold every message twice.
- Do not delete or recreate the topics or the Kafka volume. What the stream has not read is only there.
- Do not use `--allow-data-loss` before you compared the offsets, and do not make it the normal way to start.
- Do not start a second copy of the service.

## Verify the fix

- `telemetry_bronze_hourly` succeeds, and the hourly Silver DAG starts after it.
- The batch ids grow between two calls, a few minutes apart (stack names):

  ```bash
  make telemetry-bronze ARGS=status
  ```
