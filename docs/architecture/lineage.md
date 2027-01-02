# Lineage events

[ODP-235](https://github.com/FilipeOliveira94/open-data-platform/issues/235), [ODP-241](https://github.com/FilipeOliveira94/open-data-platform/issues/241) and [ODP-57](https://github.com/FilipeOliveira94/open-data-platform/issues/57), epic [`observability`](../epics/observability.md), [ADR-0010](../decisions/0010-lineage.md). Code: `src/open_data_platform/lineage.py`; for the landing, `src/open_data_platform/ingestion/bioguardia/landing_lineage.py`; for the steps from Bronze to Gold, `src/open_data_platform/lakehouse/table_lineage.py`, with `dbt_lineage.py` beside it for the files of dbt.

A step writes [OpenLineage](https://openlineage.io) events that say which files and tables it read and wrote, and which one failed. They are JSON objects in MinIO, so a reader needs no lineage server. `pipeline-oncall-agent` reads them, with its [read-only account](oncall-access.md) (ODP-218).

## Which steps write events

| Step | Events |
| --- | --- |
| `land-drop` (BioGuardia ops and finance) | The step, and one run per table file it landed or rejected |
| `wait-for-drop` | Only when it gives up: nothing while it waits, and nothing when the drop is there |
| `bronze`, `silver` | The step, and one run per table it wrote. A Bronze run without an output read deliveries that hold no rows |
| `silver-scd2` | The step, and one run per Type 2 table that had something to apply |
| `stage-quarantine` | The step, and one run for `gold_staging.quarantine_findings` when it changed |
| `dbt-build`, `gold-watershed` | The step, and one run per model that dbt ran |
| `bronze-checks`, `silver-checks`, `dbt-parse`, `dbt-reconcile`, `dbt-unit`, `ensure-catalog`, `prune-work`, `storage` | The step only: they write no table of the lakehouse |
| The landings of Olist, DummyJSON, IBGE, storefront and `olist_synth_cdc`; `landing-report`, `telemetry-silver` and its checks | None: [ODP-237](https://github.com/FilipeOliveira94/open-data-platform/issues/237) |
| The CDC consumer and the `telemetry-bronze` stream | None. Out of scope since 2026-12-02 |

## Where

| Setting | Default | Meaning |
| --- | --- | --- |
| `ODP_LINEAGE_BUCKET` | `odp-lineage` | The bucket. It holds nothing else. The first step that writes an event creates it |

```text
runs/<dag_id>/<run id>/<step>/<start of the attempt, UTC>/<number>-<START|COMPLETE|FAIL>-<job>.json
runs/ingest_bioguardia_ops/scheduled__2026-12-03T03_00_00_00_00/land-drop/2026-12-03T05:00:12.345Z/0003-COMPLETE-land-drop.bioguardia_ops.incidents.json
```

- `<dag_id>` is `make` for a step started by hand.
- In the key, characters of the run id other than letters, digits, `.`, `_` and `-` are `_`. The event has the run id unchanged.
- Every attempt has its own folder. A retry never changes an earlier one.

Each step writes a lifecycle rule for the keys under `runs/`, so MinIO deletes an event about 30 days after it was written. The rule replaces any other lifecycle rule of the bucket.

## What is in an event

**Runs.** The step has one run. Each dataset it lands or writes has another, whose `parent` facet names the step's run. Inputs and outputs are on the dataset runs: on the step itself, a landing of 25 tables would seem to make each table from every file. The step's run has them only on `FAIL`. A task that Airflow skips without running it writes no events.

**The facet `odp_run`** joins an event to the [failure line](failure-log.md) and to `lakehouse_state.step_runs`:

| Field | Value |
| --- | --- |
| `run_id`, `step`, `error_type` | As in the failure line. `error_type` is empty when nothing failed |
| `source_id` | As in the failure line. On the own run of a step from Bronze to Gold it is empty: the step works on every source. On the run of a dbt model it is the model's schema, as in `dataset_runs` |
| `layer` | As in the failure line; `raw` for the landing, whose failure line has no layer |
| `dag_id` | The Airflow DAG, or `make` |
| `dataset` | Empty on the step's own run. A Type 2 table has its own name, such as `devices_scd2`, and a dbt model the model's |
| `status` | `ran`, `skipped` (the step ran, had nothing to do and wrote no table) or `failed`; empty on `START` |

`ran` does not mean that a table was written: `bronze` and `silver` also end so when only a check or a later layer still has work. The tables written are the dataset runs.

OpenLineage's own `runId` must be a UUID. It is derived from the DAG, the run id, the step, the dataset and the start of the attempt and of the drop, so each `runId` has one `START` and at most one end, also when a landing takes the drops of two days. An event has no error message: that is in the failure line.

**Datasets**

| Dataset | `namespace` | `name` |
| --- | --- | --- |
| A file of a drop | `s3://odp-landing` | The object key |
| A raw dataset | `s3://odp-raw` | `raw/<source>/<table>`. The `subset` facet has the delivery, as `dt=…/execution_id=…` |
| Its quarantine sidecar, when the file had findings | `s3://odp-raw` | `quarantine/<source>/<table>`, with the same `subset` |
| A Bronze or Silver table | `trino://trino:8443` | `iceberg.<bronze or silver>.<source>__<dataset>`, the name in Trino. A Type 2 table ends in `_scd2` |
| The staged quarantine findings, and a Gold table | `trino://trino:8443` | `iceberg.<schema>.<table>`, the name in Trino |

The manifest of a drop is the dataset `export_manifest`. Bronze reads a raw dataset under the name and with the deliveries that the landing wrote. The `subset` lists every delivery that was read, however many: a full rebuild lists them all.

The inputs of a Bronze table come from its plan, and those of a Silver table are its Bronze table and every other Bronze or Silver table that Spark measured in the script (`table_io`), such as `deleted_records`. When the measurements cannot be read, only the Bronze table is named and the task log has `spark metrics unreadable`. The audit tables that each Silver script also writes (`silver_audit.quality_counts` and `silver_audit.changed_days`) are in no event, as Filipe decided on 2026-12-28; `table_io` has them.

A Type 2 table is built from the Bronze table of its dataset. The input of the staged findings is the sidecars that the run read: only new and replaced ones, unless it is a full run. A sidecar that disappeared is not named.

**Gold.** The official OpenLineage integration for dbt names the models and says how each one ended. It reads a copy of dbt's `manifest.json` and `run_results.json` that has only ids, names, states and times. The inputs are therefore what a model declares, not what Trino measured:

- An ephemeral model is no table in Trino. Its reader has the tables behind it as inputs.
- A model that leaves a source out while it runs still has it as an input. Before telemetry Silver exists, the telemetry marts name its tables.
- `gold_audit.gold_applied_changes` is an input that no event writes: the incremental models write it in a hook. dbt also reads `silver_audit`, which is in no event, as above.
- A model that dbt skipped, because one before it failed, has no events.
- dbt gives no times for a model that failed. Its `START` and its `FAIL` have the time at which the events were made.

**What a `FAIL` names**

| The step fails | Inputs | Outputs it was to write |
| --- | --- | --- |
| `land-drop`, on a file | That file | Its raw dataset |
| `land-drop`, on the manifest, or with no complete drop | The manifest's key | Every raw dataset of the drop |
| `land-drop`, while it checks or writes a drop: S3, the coverage, SIGTERM | Every file of the drop | Every raw dataset of the drop |
| `wait-for-drop`, on a rejected manifest. In Airflow, `land-drop` then never runs | The manifest's key | Every raw dataset of the drop |
| `wait-for-drop`, on an overdue drop | The manifest's key | None: there is no released drop |
| `bronze`, while it prepares a delivery | The raw dataset, without the delivery: the failure line's message often has it | Its Bronze table |
| `bronze`, on a table: Spark, the registration, SIGTERM | Its deliveries and their sidecars | Its Bronze table |
| `silver`, on a table: Spark, the registration, SIGTERM | Its Bronze table, and the other tables that Spark had read before it failed. None of those after SIGTERM, or when Spark left no measurements | Its Silver table |
| `bronze-checks`, `silver-checks`, on a check that failed | Every table whose check failed | None |
| `bronze-checks`, `silver-checks`, otherwise | Every table with an open check | None |
| `silver`, blocked by a Bronze check. Only by hand: in Airflow the failed check stops the run | The Bronze tables whose check is open | None |
| `silver-scd2`, blocked by a Bronze check | The Bronze tables of the Type 2 tables whose check is open | None |
| `silver-scd2`, in its Spark job or by SIGTERM | The Bronze table of every Type 2 table that had something to apply | Those Type 2 tables |
| `stage-quarantine`, before it has listed the sidecars | None | `gold_staging.quarantine_findings` |
| `stage-quarantine`, later | The sidecars it was to read | The same table |
| `stage-quarantine`, `dbt-build`, blocked by a check. Only by hand | Every Bronze and Silver table with an open check | None |
| A dbt step, on models that failed | What those models read | Their tables |
| A dbt step, on data tests that failed | The tables that those tests read, with the inputs of any failed model | Only those of a failed model |
| `dbt-unit`, on a unit test that failed. It reads made-up rows, not a table | None | None |
| A dbt step, by SIGTERM while dbt works, or when dbt leaves no results | None, and no model has a run | None |
| Before a drop or a table is chosen: login, S3, a setting, or while `silver` or `silver-scd2` plans its tables | None | None |

When no version of a drop is complete, the manifest's key is that of version 1. In `land-drop`, a rejected file or manifest also has a run of its own that fails, with the same names. So has each table on which a step from Bronze to Gold fails. A failed dbt test has no run: only the step's `FAIL` names its tables.

A dbt step that is stopped while dbt works names no table, even when dbt had built some: dbt writes its results only when it ends. Filipe accepted this on 2027-01-01.

One Spark job writes all the Type 2 tables, and it does not say which one it was writing. Each table that was waiting therefore has a `FAIL`, also one that the job had already written; the retry finds it written and does not write it again. A table counts as waiting, too, when Trino could not say whether it was.

A landing can succeed and reject a corrected version of an earlier day. The step's run is then `COMPLETE`, and the run of the rejected dataset is `FAIL`.

**When is a dataset `COMPLETE`?**

- Landing: after its whole drop landed and the coverage ledger has it. When a landing stops halfway, no dataset of that drop is `COMPLETE`, although some of its files may be in raw. The retry writes them again.
- Bronze and Silver: when Spark has written the table and the platform has registered it. The tables before a failure stay `COMPLETE`. A table can be written and not registered: its run is `FAIL`, and the retry writes it again.
- Type 2 tables: when the Spark job has written them all.
- Staged findings: when Spark has written the table and the platform has registered the sidecars.
- Gold: when dbt built the model. All these events are written after dbt has ended, so while it works there is only the step's `START`.

`COMPLETE` does not mean checked. The checks of Bronze and Silver are the next step. In Gold, a table is `COMPLETE` even when its own dbt test failed: then the step is `FAIL` and names it as an input.

## What is never in an event

Every event is built from names, times and ids. There is no field for a row, SQL, a setting, an environment variable or an error message. Before an event is written, each text in it is checked:

- A character other than letters, digits and `_ . : / = ~ + -` stops the event.
- So does a secret of the step's environment (8 characters or more), a CPF or an e-mail. Any number of 11 digits looks like a CPF.

A stopped event is counted in the task log, without the text. Generated UUIDs are not checked, because 11 digits in one would look like a CPF.

Airflow's own OpenLineage provider is in the image. `AIRFLOW__OPENLINEAGE__DISABLED` keeps it off: its events can hold the source code of a task, and for our tasks it does not know the datasets.

## When an event is missing

Lineage never fails a step. A separate thread uploads the events and stops after the first upload that fails. The step waits for it only at its end, for at most 5 seconds, and ignores SIGTERM meanwhile: what it did is done, and a stop must not change how it ends. The task log then has one line, before the failure line if there is one:

```text
lineage: 12 of 40 events not written: s3_unavailable
```

| What you see | Meaning |
| --- | --- |
| `START` without an end, and the task still runs | It is working |
| `START` without an end, and the task has ended | The process was killed (SIGKILL, power loss), or the events were lost. Look at the task log |
| No folder for an attempt | The step has no events (first table), or all were lost. Look at the task log |

Lost events are not written later. Both cases were accepted by Filipe on 2026-12-27.

## Checks

`tests/unit/infrastructure/test_lineage.py` covers the content of an event, the planted values and each way to lose one. `tests/unit/ingestion/test_bioguardia_landing_lineage.py` covers each row of "What a `FAIL` names" through the landing's command line, and that a lineage bucket that refuses, is down or hangs changes neither the result nor the files of a landing. `tests/unit/lakehouse/test_table_lineage.py` does the same for Bronze and Silver through the step's command line, on raw objects that the real landing wrote, and `test_type2_and_gold_lineage.py` for the Type 2 tables, the quarantine staging and dbt, on files like those that dbt leaves.

`scripts/odp_235_lineage_check.sh` does it with real landings, and compares the names in the events with the objects in MinIO. On 2026-12-27 and 28, on fresh volumes with BioGuardia drops at scale 0.1:

| Case | Started by | Result |
| --- | --- | --- |
| Ops and finance land | Hand | The files read and the raw folders written are exactly those in MinIO: 22 and 29 for ops, 2 and 2 for finance |
| The same run again | Hand | A second folder; the 46 events of the first attempt unchanged |
| Lineage bucket refused | Hand | The landing succeeds with the same raw files, and the log counts 46 of 46 events. It took 116 s, against 120 s and 119 s with events |
| A file with a wrong row count and made-up personal values | Hand | `FAIL` with that file and its raw dataset |
| Wrong MinIO password | Hand | No event; the count is in the log before the failure line |
| MinIO paused before the uploads | Hand | The landing succeeds, 5 s later; 45 of 46 events lost and counted |
| SIGTERM with the files already in raw | Hand | `FAIL` with `terminated`, 22 files and 22 raw datasets |
| A day that lands | Airflow | The events have Airflow's run id. The sensor that found the drop wrote none |
| A day without a drop | Airflow | `FAIL` of `wait-for-drop` with `drop_overdue` and the manifest's key |
| A manifest that names a wrong number of tables | Airflow | `FAIL` of `wait-for-drop` with `input_rejected`, the manifest's key and the 22 raw datasets. `land-drop` does not run, and raw is unchanged |

The last case is not in the script; it was run by hand, beside another day that lands. The 201 events held no secret of the environment and none of the made-up values. The 30-day rule was read back from MinIO with the expiry date of a real event; no event has reached that age yet.

`scripts/odp_241_lineage_check.sh` does it for Bronze and Silver, and compares the names with the landing's events and with Trino. On 2026-12-28, on fresh volumes with two BioGuardia ops drops at scale 0.1:

| Case | Started by | Result |
| --- | --- | --- |
| Nothing in raw | Airflow | `bronze` and `silver` are `skipped`. Airflow never ran their check tasks, and they have no event |
| Bronze cleared while it runs | Airflow | First try: 3 tables `COMPLETE`, and `FAIL` with `terminated` for the table in work. Second try, in its own folder: the other 19 |
| The rest of that run, to the Silver checks | Airflow | Bronze read the 29 deliveries that the landing wrote, 7 of them sidecars. It wrote 22 tables and Silver 22, with the names in Trino. The five `*_scd2` tables had no events before ODP-57 |
| Silver before the Bronze checks | Hand | `FAIL` with `blocked_by_check` and the 22 Bronze tables with an open check |
| Bronze checks with the lineage bucket refused | Hand | They pass, and the log counts 2 of 2 events |
| Silver with too little memory for Spark to start | Hand | `FAIL` with `spark_error`, the Bronze table and the Silver table |
| Silver `incidents` without one of its columns | Hand | `FAIL` with `spark_missing_object`. The inputs are the Bronze table and `deleted_records`, which Spark had read |
| Silver stopped while MinIO is paused | Hand | It ended after 5.4 s: 3 of 4 events lost and counted, then the failure line, and the `step_runs` row |

In each failure by hand but the last, a script compared the failure line with the events: the same ids and type, and the same table where the line names one. The line of a step blocked by checks names none. The last case is not in the script. Its 5.4 s run from `docker kill` to the end of `docker run`, removal of the container included. Without containers, the process of a stopped step ended 5.01 s after SIGTERM when MinIO hangs (four runs), against 0.003 s when no upload can start: the 5 s wait and a few milliseconds of work. Filipe accepted those milliseconds on 2026-12-28.

Silver out of memory was not reproduced: with 480 MB it wrote every table of this small drop. `test_step_failure.py` covers how that error is recognised in Spark's output, and `test_table_lineage.py` what the events name when Spark fails before its first statement or after its commit. The 307 events held no secret and none of the 48,432 names, CPFs, e-mails and phones in the drops.

`scripts/odp_57_lineage_check.sh` does it from the landing files to Gold, with one delivery of every batch source and the BioGuardia drops of one day at scale 0.1. On 2027-01-01, on fresh volumes:

| Case | Started by | Result |
| --- | --- | --- |
| From the raw objects to Gold in one run | Airflow | The same nine steps in `step_runs` and in the events. All 5 Type 2 tables, the staged findings and all 90 Gold tables have events, with the names in Trino. The Gold models name 122 tables as inputs; 9 of them are telemetry tables that did not exist yet |
| From two Gold tables back to the landing files, with nothing but the events | The events of that run and of the two landings | `mart_bioguardia_species_activity`, through `devices_scd2`: 39 names, 8 of them landing files. `fct_bioguardia_biodiversity_quality_findings`, through `quarantine_findings`: 52 names, 13 of them landing files. Only `gold_applied_changes` is written by no event |
| Every Gold model at once, with a day of telemetry | Hand | 90 tables and all 182 events, uploaded in 1.9 s after dbt ended (2.4 s in the Airflow run). The 122 input tables are all in Trino |
| `gold-watershed`, then `dbt-reconcile` | Hand | 2 tables from 7, in 6 events. `dbt-reconcile` passes, with the step only |
| `dbt-unit` | Hand | It **failed**, on a unit test that lacked an input: `FAIL` with `dbt_compile` and no table. With the input added ([ODP-249](https://github.com/FilipeOliveira94/open-data-platform/issues/249)), on 2027-01-02 UTC and a copy of these volumes, all 103 tests passed: `START` and `COMPLETE` of the step, and no table |
| Quarantine staging with too little memory for Spark | Hand | `FAIL` with `spark_error`, the 9 sidecars and `quarantine_findings` |
| The Type 2 job with too little memory for Spark | Hand | `FAIL` with `spark_error`, the 5 Bronze tables and the 5 `*_scd2` tables |
| A failed dbt test | Hand | `FAIL` with `dbt_test_failed` and the table it read. The 4 tables that dbt built are `COMPLETE` |
| A model that Trino refuses | Hand | `FAIL` with `trino_user_error`, the model's Silver table and its Gold table. The 3 tables built before it are `COMPLETE` |
| `dbt-build` stopped while dbt works | Hand | `FAIL` with `terminated` and no table, although dbt had built 3 models |

In each failure but the stop, a script compared the failure line with the events. The 666 events held no secret and none of the 48,466 names, CPFs, e-mails and phones in the drops.
