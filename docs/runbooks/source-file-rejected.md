# Source file rejected

Id: `source-file-rejected`

Error types: `input_rejected`

A drop is a folder with one file per table, a `_manifest.json` that describes them, and a `_SUCCESS` that closes it. `wait_for_drop` reads the manifest, and `land_drop` checks every file against it before it writes. One wrong file rejects the whole drop, and nothing of it reaches raw.

## Symptoms

- One of the two tasks fails once, without a retry, with `error_type=input_rejected`. The message is `<source> <date> v<version>: ` and one of:

| `step` | Message | Meaning |
| --- | --- | --- |
| `land-drop` | `<file> is listed in the manifest but missing` | The file is not in the drop |
| `land-drop` | `<file> has N bytes, the manifest says M` | The file has another size |
| `land-drop` | `<file> does not match its manifest SHA-256` | The size is right and the content is not |
| `land-drop` | `<file> has N records, the manifest says M` | The count of records differs |
| `land-drop` | `<file> is unreadable (…)` | The file cannot be read as gzip, CSV or JSON lines |
| `wait-for-drop` | `_manifest.json does not match the SHA-256 in _SUCCESS`, or a message about a field of the manifest | The manifest itself is wrong |

- After `wait-for-drop`, `land_drop` does not run (`upstream_failed`).
- A landing that succeeds can reject a **new version of an earlier day**. It writes no failure line. Its log has the same message and `stage=lookback_rejected`.
- The step `bronze` fails with `a compressed input file is cut short`: a file that is already in raw is damaged.

Messages about schema versions or columns belong to [contract-mismatch](contract-mismatch.md). `has invalid records and its contract fails the batch` belongs to [invalid-records](invalid-records.md).

## Confirm

Set `SOURCE` and `EXPORT_DATE`. Compare every file of the drop with its manifest, in the newest version:

```bash
docker compose --profile lakehouse run --rm -T --no-deps -e SOURCE -e EXPORT_DATE spark python - <<'PY'
import json, os
from open_data_platform.object_storage import client_from_env
s3, bucket = client_from_env(os.environ), "odp-landing"
day = f"{os.environ['SOURCE']}/export_date={os.environ['EXPORT_DATE']}/"
pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=day)
sizes = {o["Key"]: o["Size"] for page in pages for o in page.get("Contents", ())}
versions = {int(key[len(day):].split("/")[0].partition("=")[2]) for key in sizes}
print("versions:", sorted(versions) or "none")
if versions:
    drop = f"{day}export_version={max(versions)}/"
    print("_SUCCESS:", "present" if drop + "_SUCCESS" in sizes else "missing")
    if drop + "_manifest.json" in sizes:
        manifest = json.load(s3.get_object(Bucket=bucket, Key=drop + "_manifest.json")["Body"])
        for table in manifest["tables"]:
            size = sizes.get(drop + table["file"])
            state = "ok" if size == table["bytes"] else "DIFFERENT"
            print(state, table["file"], "bytes:", size, "manifest:", table["bytes"])
PY
```

When every size is `ok`, the message of the failure line is the evidence: the landing also compares the SHA-256 and the number of records.

## Next step

1. Send the owner of the source the message and the lines that are not `ok`. Ask for a new delivery of the day as the next `export_version`, with every table and a new manifest.
2. When it is there, land the day again. This clears the failed tasks of its run and takes the newest released version:

   ```bash
   docker compose --profile orchestration exec -T airflow-scheduler \
     airflow tasks clear "ingest_$SOURCE" --only-failed --yes \
     --start-date "${EXPORT_DATE}T03:00:00+00:00" --end-date "${EXPORT_DATE}T03:00:00+00:00"
   ```

   Without it, the landing of any of the next seven days picks up a version 2 or higher by itself.
3. Later days are not blocked. Let them land.

When `bronze` says that a file in raw is cut short, stop and take it to the owner of the platform. Every source waits until that object is right.

## Do not

- Do not change a file, the manifest or `_SUCCESS` so that they agree. The check would pass on data that is not complete.
- Do not copy files into the raw bucket by hand, and do not delete raw or Bronze objects.
- Do not mark `wait_for_drop` or `land_drop` as successful. Airflow would start a refresh without the data, and the day would stay a gap.
- Do not write to `ingestion_state` or `lakehouse_state` by hand.

## Verify the fix

The day has a row, with the version that landed:

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<SQL
SELECT execution_id, row_count, recorded_at FROM ingestion_state.extract_coverage
WHERE source_id = '$SOURCE' AND dataset = 'export_manifest' AND execution_id LIKE '$EXPORT_DATE-v%';
SQL
```

The next run of `transform_lakehouse` ends without a failed step.
