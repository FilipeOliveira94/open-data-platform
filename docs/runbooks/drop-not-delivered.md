# Drop not delivered

Id: `drop-not-delivered`

Error types: `drop_overdue`

The landing of a day waits for a complete drop: a folder with `_SUCCESS`, whose manifest has a `released_at` that has passed. It gives up 12 hours after the expected time, which is 02:00 of the next day for `bioguardia_ops` and 06:00 for `bioguardia_finance`, local time (UTC-3).

## Symptoms

- `wait_for_drop` fails without a retry: `step=wait-for-drop error_type=drop_overdue message="<source> <date>: no released drop by the release deadline"`.
- `land_drop` does not run (`upstream_failed`), or, when it was started by hand, fails with `no complete, released drop`.
- The later days land. Only this day is a gap.

## Confirm

Set `SOURCE` and `EXPORT_DATE`.

1. Ask the landing what it sees. It prints `status=ready`, `waiting` or `overdue`. With `input_rejected` the drop is there and its manifest is wrong: [source-file-rejected](source-file-rejected.md) or [contract-mismatch](contract-mismatch.md):

   ```bash
   docker compose --profile orchestration exec -T airflow-scheduler \
     python -m open_data_platform.ingestion.bioguardia.landing status \
     --source "$SOURCE" --export-date "$EXPORT_DATE"
   ```

2. List what is in the landing bucket for that day:

   ```bash
   docker compose exec -T minio sh -c 'MC_HOST_odp="http://$MINIO_ROOT_USER:$MINIO_ROOT_PASSWORD@localhost:9000" \
     mc ls --recursive "odp/$1"' sh "odp-landing/$SOURCE/export_date=$EXPORT_DATE/"
   ```

   | What you see | Meaning |
   | --- | --- |
   | Nothing | The source sent nothing for that day |
   | Files without `_SUCCESS` | The delivery started and did not end |
   | Files and `_SUCCESS`, and the status is not `ready` | The `released_at` of the manifest is still ahead |

3. See whether other days are missing too. The report exits with status 1 when there is a gap. (stack names)

   ```bash
   make coverage-report SOURCE="$SOURCE" FREQUENCY=daily
   ```

One missing day points to the delivery of that day. Every day missing since some point points to the source, or to a landing bucket that is not the one the source writes to.

## Next step

1. Ask the owner of the source for the day, and for a complete drop when it is half there.
2. When the status is `ready`, run the day again. This clears its failed tasks:

   ```bash
   docker compose --profile orchestration exec -T airflow-scheduler \
     airflow tasks clear "ingest_$SOURCE" --only-failed --yes \
     --start-date "${EXPORT_DATE}T03:00:00+00:00" --end-date "${EXPORT_DATE}T03:00:00+00:00"
   ```

A day that arrives late as version 1 is not picked up by later runs. It needs this step.

## Do not

- Do not write `_SUCCESS` yourself to make a half delivery look complete.
- Do not copy the files of another day into the folder of this one.
- Do not mark `wait_for_drop` or `land_drop` as successful. The day would stay a gap that nobody sees in Airflow.
- Do not add a row to `ingestion_state.extract_coverage` by hand to close the gap.

## Verify the fix

- The status command above prints `status=ready`, and `land_drop` of that day succeeded.
- The day has a row:

  ```bash
  docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<SQL
  SELECT execution_id, row_count, recorded_at FROM ingestion_state.extract_coverage
  WHERE source_id = '$SOURCE' AND dataset = 'export_manifest' AND execution_id LIKE '$EXPORT_DATE-v%';
  SQL
  ```
