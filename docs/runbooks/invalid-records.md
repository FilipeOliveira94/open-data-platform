# Invalid records

Id: `invalid-records`

Error types: `input_rejected`, `spark_bad_value`

The landing checks every record against its contract: required fields, types, ranges, duplicate keys and references to other tables. An invalid record is not dropped. It goes to Bronze with its reasons, a finding is kept beside the raw file, and the contract says what Silver does with it: `quarantine_flag` keeps it with `_quarantined = true`, `quarantine_exclude` leaves it out, and `fail_batch` rejects the drop.

## Symptoms

- Most often nothing fails. `finding_count` in the log of the landing (`stage=file_verified`, `stage=drop_landed`) is above 0, or a quality number in Gold moves.
- `input_rejected` with `<file> has invalid records and its contract fails the batch`.
- `spark_bad_value`, for example `Spark CAST_INVALID_INPUT`: a step met a value it cannot convert, which the contract did not catch. The line names the dataset.

## Confirm

1. Count the findings by reason:

   ```bash
   docker compose --profile lakehouse exec -T trino odp-trino --output-format TSV_HEADER \
     --execute "SELECT source_id, dataset, reason, field_name, silver_action, count(*) AS findings \
     FROM iceberg.gold_staging.quarantine_findings GROUP BY 1, 2, 3, 4, 5 ORDER BY findings DESC LIMIT 30"
   ```

2. Set `SOURCE` and `DATASET`, and see whether they are new. A steady small number is normal for a source; a jump on one day is a problem of that delivery:

   ```bash
   docker compose --profile lakehouse exec -T trino odp-trino --output-format TSV_HEADER \
     --execute "SELECT regexp_extract(quarantine_object_key, 'dt=([0-9-]+)', 1) AS day, reason, count(*) AS findings \
     FROM iceberg.gold_staging.quarantine_findings \
     WHERE source_id = '$SOURCE' AND dataset = '$DATASET' GROUP BY 1, 2 ORDER BY 1 DESC, 3 DESC LIMIT 60"
   ```

3. Compare with the size of each delivery:

   ```bash
   docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<SQL
   SELECT execution_id, row_count, recorded_at FROM ingestion_state.extract_coverage
   WHERE source_id = '$SOURCE' AND dataset = '$DATASET' ORDER BY window_start DESC LIMIT 14;
   SQL
   ```

The findings reach this table with the next refresh after a landing, so the newest day can be missing. The log of its landing has the count per file.

## Next step

| What you found | Do |
| --- | --- |
| A steady small share, as on other days | Nothing. The records are kept and counted |
| A jump on one day | Send the owner of the source the dataset, the reason, the field and the count. Ask for a corrected delivery as the next `export_version` |
| Every record of a field, from one day on | The meaning or type of the field changed: [contract-mismatch](contract-mismatch.md) |
| `spark_bad_value` | The contract lets a value through that a step cannot use. Fix the contract or the step in a pull request. The dataset stays pending, and its table keeps its last good version |

A corrected version of one of the last seven days lands by itself with the next landing of that source. After the landing or the fix, run a refresh when none has started:

```bash
docker compose --profile orchestration exec -T airflow-scheduler airflow dags trigger transform_lakehouse
```

## Do not

- Do not delete findings, or rows of Bronze or Silver, to make the number smaller.
- Do not correct values in raw, Bronze or Silver by hand. The correction comes from the source.
- Do not widen a type or a range in the contract because of a few records.
- Do not copy the records into a ticket or a chat. They can hold personal data. Counts, reasons and field names are enough.

## Verify the fix

- The second command shows the corrected day without the jump. The findings of a day follow the version that is in force.
- The step that failed with `spark_bad_value` succeeds in the next run.
