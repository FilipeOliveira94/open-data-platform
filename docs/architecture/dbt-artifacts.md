# Published dbt artifacts

[ODP-139](https://github.com/FilipeOliveira94/open-data-platform/issues/139), epic [`metrics-access`](../epics/metrics-access.md).

Every successful Gold build publishes dbt's `manifest.json` and `semantic_manifest.json` to MinIO, so tools outside the platform (`governed-metrics-mcp`, `pipeline-oncall-agent`) read the models, lineage and metrics of the build that produced the data. They read the files; they never run dbt or write to the bucket.

## Where

| Setting | Default | Meaning |
| --- | --- | --- |
| `ODP_DBT_ARTIFACTS_BUCKET` | `odp-dbt-artifacts` | The bucket. It holds nothing else, so a reader policy can grant read on this one bucket. Created on the first publish |
| `ODP_DBT_ARTIFACT_KEEP_RUNS` | `30` | Per-run copies kept. A value that is not a positive integer fails the `dbt-build` step before it writes |

Keys in the bucket:

```text
runs/<UTC yyyymmddThhmmssZ>__<run label>/manifest.json
runs/<UTC yyyymmddThhmmssZ>__<run label>/semantic_manifest.json
runs/<UTC yyyymmddThhmmssZ>__<run label>/run.json
latest/manifest.json
latest/semantic_manifest.json
latest/run.json
```

The run label is the Airflow `run_id` (or the Make `RUN_LABEL`) with unsafe path characters replaced, the same name as the run's work folder under `/opt/odp/work`. The UTC stamp is the publish time, so key order is publish order. A `runs/` prefix is never rewritten after its build.

`run.json`:

| Field | Meaning |
| --- | --- |
| `run_label` | The Airflow `run_id` unchanged, the same value as `run_id` in the [failure line](failure-log.md) and `run_label` in `lakehouse_state.step_runs` (ODP-54). Builds before ODP-54 hold the run label above |
| `run_prefix` | `runs/<stamp>__<run label>/`, where the immutable copy of this build lives |
| `published_at` | UTC publish time |
| `dbt_version`, `invocation_id` | From the manifest's `metadata` |
| `files.<name>.sha256`, `files.<name>.bytes` | Hash and size of each published file |

## When

The `dbt-build` step of `medallion_build` (the `dbt_build` task of `transform_lakehouse`, and `make dbt-build`, `live-gold`, `live-refresh`, `live-rebuild`) publishes after `dbt build` exits 0 and before it clears the Gold pending flag:

1. Read both files from the run's `dbt-target/`, sanitize the manifest, and scan both for secrets. Nothing is written until both pass.
2. Write the three files under `runs/<stamp>__<run label>/`.
3. Copy `manifest.json` and `semantic_manifest.json` to `latest/`, then write `latest/run.json` last.
4. Clear the Gold marks read before the build (one per Silver dataset since ODP-147), then prune old runs. A build selects only the models downstream of the pending Silver datasets, so `run.json` and `run_results.json` cover those models; `manifest.json` always describes the whole project.

| Case | Result |
| --- | --- |
| `dbt build` fails or a model errors (partial build) | dbt exits non-zero; nothing is published; `latest/` stays on the previous good build; Gold stays pending |
| Publish fails (MinIO error, missing file, a secret found) | The step fails before Gold is cleared; the task retry or the next refresh rebuilds and publishes again. `latest/run.json` still names the previous good build |
| Prune fails | A warning on stderr; Gold stays built. The next publish prunes again |
| Gold not pending | The step skips; nothing is published |

`semantic_manifest.json` holds the BioGuardia semantic models and metrics (ODP-140, [semantic layer](semantic-layer.md)). Its relations name catalog `iceberg`; a reader on the read-only user maps them to `iceberg_readonly`.

## How a reader finds the latest build

1. Read `latest/run.json`.
2. Read the two files from its `run_prefix` (they never change), or read them from `latest/` and compare each one's sha256 with `run.json`.

A reader that reads `latest/manifest.json` and `latest/semantic_manifest.json` without `run.json` can, during a publish, get one file from each of two builds. Reading `run_prefix` avoids that.

## What is removed before publishing

The published manifest keeps every top-level key of dbt's schema (v12), so a reader that validates it still parses it. These parts carry values rather than definitions and are emptied:

| Part | Why |
| --- | --- |
| `metadata.env` | dbt copies every `DBT_ENV_CUSTOM_ENV_*` variable, value included |
| `metadata.user_id` | dbt's anonymous tracking id |
| `unit_tests` | Fixture rows of `dbt/models/*/unit_tests.yml` (synthetic, person-shaped: customer cities, ids) |
| Unit tests in `disabled` | Same rows, for a disabled unit test |

Then both files are scanned for the value of every environment variable whose name contains `PASSWORD`, `SECRET`, `TOKEN`, `CREDENTIAL`, `FERNET`, `ACCESS_KEY` or a `KEY` word, ends in `_CONN`, or starts with `DBT_ENV_CUSTOM_ENV_` or `DBT_ENV_SECRET_`, plus `MINIO_ROOT_USER` (the MinIO access key). A hit fails the publish; the error names the variable, never the value.

Limits:

- The sanitizer removes known parts; it does not keep only known ones. A new dbt field that carries row values would be published until it is added here. Model SQL (`raw_code`, `compiled_code`) and test definitions stay, as in the repository.
- The secret scan skips values shorter than 8 characters (the local default `POSTGRES_PASSWORD=odp` would match ordinary model text). A secret that short is not caught.
- The scan only knows the environment of the process that publishes. A secret that is not in it is not caught.
- The manifest keeps container paths such as `original_file_path`; it has no host path.

`tests/unit/lakehouse/test_dbt_artifacts.py` plants a secret in the environment, a `DBT_ENV_CUSTOM_ENV_*` value and a unit-test row value in a manifest written by dbt 1.12.6, checks each is in dbt's output, and checks none is in any published object.

## Retention

The publish keeps the `ODP_DBT_ARTIFACT_KEEP_RUNS` newest `runs/` prefixes (by key, so by publish time) and deletes the rest. It never deletes the prefix `latest/run.json` names. `latest/` is overwritten by each build and never pruned.

## Access

The bucket is in the Compose MinIO, reached with the MinIO credentials of `.env`. `pipeline-oncall-agent` reads it with an account of its own, which cannot write ([on-call access](oncall-access.md), ODP-218).
