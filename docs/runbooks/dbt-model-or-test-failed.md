# dbt model or test failed

Id: `dbt-model-or-test-failed`

Error types: `dbt_compile`, `dbt_test_failed`, `dbt_error`, `trino_user_error`

`dbt_build` builds the Gold models behind the Silver tables that changed, and tests each one after it is built. Models are replaced one at a time. A test that fails therefore leaves the **new** data of that model visible, and skips the models after it.

## Symptoms

| `error_type` | Meaning |
| --- | --- |
| `dbt_test_failed` | A test found rows it should not find. `source_id` and `dataset` name the model |
| `trino_user_error` | Trino refused the SQL of a model or of a check: a wrong type, a value it cannot convert, a missing column |
| `dbt_compile` | The project does not parse. No model ran |
| `dbt_error` | Anything else dbt reported |

- `dbt_build` fails three times. The later tries build the same models again.
- `reconcile_gold` fails: a total in Gold differs from its source.
- Gold stays pending, and `latest/` in the bucket `odp-dbt-artifacts` stays on the last good build.

## Confirm

1. Set `RUN_ID`. List the models and tests that did not pass, with the number of rows each test found:

   ```bash
   docker compose --profile lakehouse run --rm -T --no-deps -e RUN_ID spark python - <<'PY'
   import json, os
   from open_data_platform.lakehouse.medallion_build import run_dir
   path = run_dir(os.environ["ODP_WORK_ROOT"], os.environ["RUN_ID"]) / "dbt-target" / "run_results.json"
   if not path.is_file():
       raise SystemExit("no results: dbt stopped before its first model, or the folder is older than 7 days")
   results = json.loads(path.read_text())["results"]
   print(len(results), "models and tests ran")
   for item in results:
       if item["status"] not in ("success", "pass"):
           print(item["status"], item["unique_id"], "rows:", item.get("failures"))
   PY
   ```

2. See whether the inputs changed. This lists what the last run read and wrote:

   ```bash
   docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<SQL
   SELECT layer, source_id, dataset, status, mode, rows_written, table_rows
   FROM lakehouse_state.dataset_runs WHERE run_label = '$RUN_ID' ORDER BY layer, source_id, dataset;
   SQL
   ```

3. For `dbt_compile`, parse the project again. dbt prints the file and the line. (stack names)

   ```bash
   make dbt-parse
   ```

Then find the cause:

| What failed | Look at |
| --- | --- |
| `unique` or `not_null` on a key | Duplicate or empty keys in the Silver table behind the model |
| `relationships` | A parent that did not arrive, or arrived later |
| `column_types` | A contract that changed: [contract-mismatch](contract-mismatch.md) |
| A test tagged `reconciliation` | The totals of the source and of the layer it names |
| `error` on a model, and `skipped` on many | The first `error`. The skipped ones only wait for it |
| Everything, after a change of the code | The last commit in `dbt/` |

## Next step

1. Fix the cause: the input (new data from the source, a corrected contract) or the model or test, in a pull request.
2. Start a run. Gold is still pending, so `dbt_build` builds the same models again, even when nothing new arrived:

   ```bash
   docker compose --profile orchestration exec -T airflow-scheduler airflow dags trigger transform_lakehouse
   ```

   By hand, only Gold (stack names):

   ```bash
   make dbt-build
   ```

3. Tell the readers of the marts named in the first list that their numbers are in doubt until the test passes.

## Do not

- Do not lower a test, add an exception or set it to `warn` to get a green run. First explain the rows it found.
- Do not delete rows from a Gold or Silver table by hand.
- Do not drop a model's table to force a full build.
- Do not write to `lakehouse_state.pending_layers` by hand.

## Verify the fix

The last run of `dbt-build` has the status `ran`, and nothing of Gold is pending:

```bash
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d iceberg' <<'SQL'
SELECT started_at, run_label, status, error_type FROM lakehouse_state.step_runs
WHERE step = 'dbt-build' ORDER BY started_at DESC LIMIT 3;
SELECT count(*) AS pending_gold FROM lakehouse_state.pending_layers WHERE layer = 'gold';
SQL
```
