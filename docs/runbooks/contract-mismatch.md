# Contract or schema mismatch

Id: `contract-mismatch`

Error types: `input_rejected`, `spark_missing_object`

Each dataset has a contract in `config/contracts/<source>/<dataset>.yaml`: its fields, their types and the schema versions it accepts. A source that adds, removes or renames a column needs a new version of the contract first.

## Symptoms

- `wait_for_drop`, which reads the manifest, fails without a retry with `step=wait-for-drop error_type=input_rejected` and one of the messages below. `land_drop` does not run (`upstream_failed`). Started by hand, it fails with the same message.

| Message | Meaning |
| --- | --- |
| `<table> schema version N is not one contract version M accepts` | The source announced a new schema version |
| `<table> schema version N does not match contract version M` | The columns differ and the version was not raised |
| `manifest table N has no contract` | A table the platform does not know |
| `manifest lacks expected tables …` | A table of the contracts is not in the manifest |
| `manifest format of <table> does not match its contract` | Another file format or compression |

- `bronze` fails with `manifest columns … are not contract fields`, or with a contract named in the message.
- `spark_missing_object`: a table or column that a step reads does not exist, such as `Spark TABLE_OR_VIEW_NOT_FOUND`.
- `configuration` with the name of a contract: the contract file itself is wrong.
- The dbt tests `column_types` fail after a contract changed: the tables still have the old types.

## Confirm

For a drop, set `SOURCE` and `EXPORT_DATE`, and compare the columns of its newest manifest with the contracts:

```bash
docker compose --profile lakehouse run --rm -T --no-deps -e SOURCE -e EXPORT_DATE spark python - <<'PY'
import json, os
from open_data_platform.contracts.load import load_contracts
from open_data_platform.object_storage import client_from_env
s3, bucket, source = client_from_env(os.environ), "odp-landing", os.environ["SOURCE"]
contracts = {c.dataset: c for c in load_contracts() if c.source_id == source}
day = f"{source}/export_date={os.environ['EXPORT_DATE']}/"
pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=day)
keys = [o["Key"] for page in pages for o in page.get("Contents", ()) if o["Key"].endswith("/_manifest.json")]
newest = max(keys, key=lambda key: int(key.split("/")[-2].partition("=")[2]))
for table in json.load(s3.get_object(Bucket=bucket, Key=newest)["Body"])["tables"]:
    name, version = table["table"], table["schema_version"]
    if name not in contracts:
        print("NO CONTRACT", name)
        continue
    contract = contracts[name]
    known = version in contract.schema_versions
    fields = (contract.for_schema_version(version) if known else contract).fields
    sent, wanted = {c["name"] for c in table["columns"]}, {f.name for f in fields}
    print("ok" if known and sent == wanted else "DIFFERENT", name, "schema version", version,
          "new columns:", sorted(sent - wanted), "missing columns:", sorted(wanted - sent))
PY
```

For a missing table or column, set `SOURCE` and `DATASET` and see what exists:

```bash
docker compose --profile lakehouse exec -T trino odp-trino --output-format TSV \
  --execute "SELECT table_schema, count(*) FROM iceberg.information_schema.tables GROUP BY 1 ORDER BY 1; \
  SELECT table_schema, column_name, data_type FROM iceberg.information_schema.columns \
  WHERE table_schema IN ('bronze', 'silver') AND table_name = '${SOURCE}__${DATASET}' ORDER BY 1, ordinal_position"
```

## Next step

1. Ask the owner of the source whether the change was intended.
2. **Not intended:** ask for a new version of the day with the agreed columns.
3. **Intended:** change the contract in a pull request, as `config/contracts/README.md` says: raise `contract_version`, add a `changelog` note, and give a new column `since_schema_version`. Older files then stay valid.
4. When either is done, land the day again:

   ```bash
   docker compose --profile orchestration exec -T airflow-scheduler \
     airflow tasks clear "ingest_$SOURCE" --only-failed --yes \
     --start-date "${EXPORT_DATE}T03:00:00+00:00" --end-date "${EXPORT_DATE}T03:00:00+00:00"
   ```

5. **A table that was never built:** run a refresh. It builds what is pending:

   ```bash
   docker compose --profile orchestration exec -T airflow-scheduler airflow dags trigger transform_lakehouse
   ```

A changed **type** also needs every table built again from raw. That takes long and rewrites everything, so it is a planned step of the owner of the platform, not of this runbook.

## Do not

- Do not loosen the contract only to make the landing pass. Agree with the owner of the source first.
- Do not edit the manifest of a drop, and do not rename columns in its files.
- Do not `ALTER`, drop or recreate a Bronze or Silver table by hand.
- Do not extract old days from the source again to get the new column. A row that was deleted there since then would be lost.

## Verify the fix

- The first command prints `ok` for every table, and `land_drop` of the day succeeded.
- The next run of `transform_lakehouse` succeeds, the `column_types` tests of `dbt_build` included.
