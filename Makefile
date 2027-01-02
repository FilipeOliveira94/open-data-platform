# Open Data Platform — common developer commands
# Requires: uv, Docker Compose v2, and optionally GNU make.

UV ?= uv
COMPOSE ?= docker compose
PYTEST ?= $(UV) run pytest
RUFF ?= $(UV) run ruff

.PHONY: help setup sync stack-names trino-auth oncall-access lint format test test-unit test-minio spark-ivy-warm live-bronze live-silver live-scd2 live-refresh live-rebuild live-prune-work coverage-report stage-quarantine dbt-parse dbt-build dbt-test-reconciliation dbt-unit live-gold kafka-spark-probe kafka-spark-probe-drill kafka-spark-probe-trino cdc-up cdc-status cdc-stop cdc-drop cdc-demo cdc-stream cdc-stream-stop cdc-stream-rebuild telemetry-bronze-up telemetry-bronze-stop telemetry-bronze telemetry-bronze-drill telemetry-silver telemetry-silver-check telemetry-backfill runtime-build up airflow-up down ps logs clean

# One run label per make invocation (ADR-0024). The work directory and the
# staging keys carry it, so a make run and an Airflow run never share staging.
RUN_LABEL := make-$(shell date -u +%Y%m%dT%H%M%SZ)
# Empty: incremental refresh. live-rebuild passes --full-rebuild.
REFRESH_FLAGS ?=

# One medallion step in the shared runtime image (Spark + dbt, P3-03).
# Make and the Airflow transform DAGs call the same medallion_build module.
define medallion_step
$(COMPOSE) --profile lakehouse run --rm -T spark python -m open_data_platform.lakehouse.medallion_build $(1) --run-label $(RUN_LABEL) $(REFRESH_FLAGS)
endef

# Host path mounted at /tmp/.ivy2 in the Spark service (P2-08).
SPARK_IVY_DIR ?= .local/spark-ivy

# The runtime image runs as uid 50000 (earlier Spark image: uid 185); the bind
# mount must be writable by that user.
# One line: a newline in this macro starts a new Make shell and drops the
# environment sourced in the same recipe. chmod may fail on jars created by
# uid 185; those files stay readable and must not abort `set -e`.
define spark_ivy_dirs
	mkdir -p "$(SPARK_IVY_DIR)/cache" "$(SPARK_IVY_DIR)/jars" "$(SPARK_IVY_DIR)/local"; chmod -R a+rwX "$(SPARK_IVY_DIR)" || true
endef

# A cold cache (a new worktree) is warmed before the first Spark step, which
# otherwise fails at Bronze.
WARM_IVY = $(COMPOSE) --profile lakehouse run --rm -T spark /opt/odp/spark/warm_ivy.sh
define ensure_spark_ivy
	$(spark_ivy_dirs); ls "$(SPARK_IVY_DIR)"/jars/*iceberg-spark-runtime*.jar "$(SPARK_IVY_DIR)"/jars/*spark-sql-kafka*.jar >/dev/null 2>&1 || $(WARM_IVY)
endef

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"; printf "Targets:\n"} /^[a-zA-Z_-]+:.*?##/ { printf "  %-22s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

setup: sync ## Install Python 3.12 toolchain and package (via uv)
	@echo "Setup complete. Copy .env.example to .env if you need local overrides."

sync: ## Sync dependencies from uv.lock
	$(UV) sync

lint: ## Run Ruff linter and check Markdown tables for an empty header
	$(RUFF) check src tests airflow docker/airflow
	python3 scripts/check_markdown_tables.py

format: ## Format with Ruff
	$(RUFF) format src tests airflow docker/airflow
	$(RUFF) check --fix src tests airflow docker/airflow

test: ## Run unit tests (no Compose services required), DagBag and dbt checks included
	$(UV) run --group airflow --group dbt pytest tests/unit

test-unit: test ## Alias for test

test-minio: ## MinIO write/read smoke (Compose MinIO must be healthy)
	@set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(PYTEST) tests/integration/infrastructure/test_minio_smoke.py

stack-names: ## Remove another checkout's stopped fixed-name containers (volumes kept); stop if one runs
	@scripts/stack_names.sh

trino-auth: stack-names ## Create missing Trino secrets in ODP_TRINO_SECRETS_DIR; TRINO_AUTH_ARGS="--rotate NAME" replaces one (ODP-141)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(UV) run python -m open_data_platform.trino_auth setup $(TRINO_AUTH_ARGS)

# No prerequisite, on purpose: stack-names and trino-auth remove stopped
# containers of other projects, and this only asks the running services.
oncall-access: ## Read-only accounts of pipeline-oncall-agent on the running stack; ONCALL_ARGS="--rotate trino" or "--remove airflow" (ODP-218, ODP-252)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(UV) run python -m open_data_platform.oncall_access $(ONCALL_ARGS)

spark-ivy-warm: trino-auth ## Download pinned Spark lakehouse jars into .local/spark-ivy (P2-08)
	@set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(spark_ivy_dirs); \
	$(COMPOSE) up -d --wait postgres minio; \
	$(WARM_IVY)

live-bronze: trino-auth ## Promote new raw objects into Bronze, then Trino count checks (runtime image)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) up -d --wait postgres minio; \
	$(call medallion_step,ensure-catalog); \
	$(COMPOSE) --profile lakehouse up -d --wait trino; \
	$(call medallion_step,bronze); \
	$(call medallion_step,bronze-checks)

live-silver: trino-auth ## Rebuild the Silver tables pending after Bronze and the SCD2 tables, then Trino checks (runtime image)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) up -d --wait postgres minio; \
	$(COMPOSE) --profile lakehouse up -d --wait trino; \
	$(call medallion_step,silver); \
	$(call medallion_step,silver-scd2); \
	$(call medallion_step,silver-checks)

live-scd2: trino-auth ## SCD Type 2 tables from the BioGuardia Bronze executions, then Silver checks (ODP-174, ODP-96); REFRESH_FLAGS=--full-rebuild rebuilds
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) up -d --wait postgres minio; \
	$(COMPOSE) --profile lakehouse up -d --wait trino; \
	$(call medallion_step,silver-scd2); \
	$(call medallion_step,silver-checks)

stage-quarantine: trino-auth ## Stage MinIO quarantine JSONL into iceberg.gold_staging.quarantine_findings
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) up -d --wait postgres minio; \
	$(call medallion_step,stage-quarantine)

dbt-parse: trino-auth ## Parse the Gold dbt project in the runtime image
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(COMPOSE) --profile lakehouse up -d --wait trino; \
	$(call medallion_step,dbt-parse)

dbt-build: trino-auth ## Build Gold models and schema tests (excludes reconciliation)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(COMPOSE) --profile lakehouse up -d --wait trino; \
	$(call medallion_step,dbt-build)

dbt-test-reconciliation: trino-auth ## Run reconciliation tests (separate from live-gold; weekly reconcile_gold DAG)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(COMPOSE) --profile lakehouse up -d --wait trino; \
	$(call medallion_step,dbt-reconcile)

dbt-unit: trino-auth ## Run dbt unit tests on fixtures (needs Trino and built parents; outside dbt-build)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(COMPOSE) --profile lakehouse up -d --wait trino; \
	$(call medallion_step,dbt-unit)

live-gold: stage-quarantine dbt-build ## Stage quarantine sidecars then build Gold models (while Gold is pending)

live-refresh: trino-auth ## Incremental refresh, the same steps as transform_lakehouse (ADR-0024)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) up -d --wait postgres minio; \
	$(call medallion_step,ensure-catalog); \
	$(COMPOSE) --profile lakehouse up -d --wait trino; \
	$(call medallion_step,bronze); \
	$(call medallion_step,bronze-checks); \
	$(call medallion_step,silver); \
	$(call medallion_step,silver-scd2); \
	$(call medallion_step,silver-checks); \
	$(call medallion_step,stage-quarantine); \
	$(call medallion_step,dbt-build)

live-rebuild: ## Rebuild every table from all complete raw objects (contract change or recovery; never scheduled)
	$(MAKE) live-refresh REFRESH_FLAGS=--full-rebuild

live-prune-work: trino-auth ## Delete run scratch folders in odp_lakehouse_work older than ODP_WORK_RETENTION_DAYS (P3-10)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(COMPOSE) --profile lakehouse run --rm -T --no-deps spark python -m open_data_platform.lakehouse.medallion_build prune-work --run-label $(RUN_LABEL)

# daily or weekly. Exit status 1 when the report finds a gap or an overlap.
# SOURCE: olist_synth_cdc (daily, weekly), bioguardia_ops or bioguardia_finance
# (daily, ODP-94).
FREQUENCY ?= daily
SOURCE ?= olist_synth_cdc
coverage-report: trino-auth ## Gap and overlap report of the extract windows (SOURCE=…, FREQUENCY=daily|weekly; P3-06, ODP-94)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(COMPOSE) up -d --wait postgres; \
	$(COMPOSE) --profile lakehouse run --rm -T --no-deps spark python -m open_data_platform.ingestion.coverage report --source $(SOURCE) --frequency $(FREQUENCY)

# Roles and publication on POSTGRES_DB (ODP-43). Idempotent. The CDC password
# reaches the container by name (-e), never in argv.
source-roles: trino-auth ## Create or update the read-only extract role, the CDC role and publication (ODP-43)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(COMPOSE) up -d --wait postgres; \
	$(COMPOSE) --profile lakehouse run --rm -T --no-deps -e AIRFLOW_DB -e ODP_CDC_USER -e ODP_CDC_PASSWORD spark python -m open_data_platform.ingestion.olist_synth_cdc setup-roles

sources-requirements: ## Export docker/sources/requirements.txt from uv.lock (project deps + sources group)
	$(UV) export --no-default-groups --group sources --format requirements-txt --no-emit-project --frozen -o docker/sources/requirements.txt

sources-build: ## Build the odp-sources image (BioGuardia simulators, P11-02)
	docker compose build bioguardia-ops-export

sources-up: stack-names ## Start the BioGuardia export service (profile sources)
	docker compose --profile sources up -d bioguardia-ops-export

bioguardia-export: ## Publish BioGuardia drops: START=YYYY-MM-DD END=YYYY-MM-DD [WORKERS=4] [ARGS=--allow-future]
	@test -n "$(START)" && test -n "$(END)" || (echo "START and END are required" >&2; exit 2)
	docker compose --profile sources run --rm bioguardia-ops-export export generate --start $(START) --end $(END) --workers $(or $(WORKERS),4) $(ARGS)

# ODP-187: the BioGuardia Gold history, in its own Compose project with volumes
# on /home (docs/architecture/bioguardia-history.md). Never add a live check to it.
.PHONY: bioguardia-history
bioguardia-history: ## The BioGuardia Gold history: STEP=up|stop|status|verify|load
	@test -n "$(STEP)" || (echo "STEP is required: up, stop, status, verify or load" >&2; exit 2)
	$(UV) run python scripts/bioguardia_history.py $(STEP)

stream-up: stack-names ## Start Kafka, create the telemetry topics, and start the BioGuardia producer (profile streaming)
	docker compose --profile streaming up -d kafka kafka-init bioguardia-telemetry

stream-stop: ## Stop the BioGuardia producer and Kafka (keeps the log volume and checkpoint)
	docker compose --profile streaming stop bioguardia-telemetry kafka

# ODP-44: Debezium Connect on the shared broker (profiles streaming + cdc).
# docs/architecture/debezium-cdc.md
cdc-up: source-roles ## Start Kafka and Debezium, create the topics, register the olist-synth connector
	$(COMPOSE) --profile streaming --profile cdc up -d --wait debezium
	$(COMPOSE) --profile streaming --profile cdc run --rm -T debezium-init

cdc-status: ## Debezium connector and task state, and the replication slot position
	bash scripts/cdc.sh status

cdc-stop: ## Stop the Debezium worker (keeps the slot, offsets and topics)
	$(COMPOSE) --profile streaming --profile cdc stop debezium

cdc-drop: ## Delete the connector, its offsets and the slot; the next cdc-up takes a new snapshot
	bash scripts/cdc.sh drop

# ODP-45: scratch insert, update and delete, checked on each table topic.
# docs/architecture/cdc-event-schema.md. Prints ops and column names only.
cdc-demo: ## Insert, update and delete a scratch order chain and check its CDC events (needs cdc-up)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(UV) run --group sources python scripts/cdc_demo.py

stream-check: ## Measure the stream for MINUTES (default 60): end-offset deltas per topic, CPU, memory, disk
	bash scripts/p11_03_stream_check.sh $(or $(MINUTES),60)

# P11-04: Spark Structured Streaming on Kafka probe. Needs `make stream-up`
# first. ARGS is one kafka_probe.py mode: run, drain, rewind-commit, check, drop.
kafka-spark-probe: trino-auth ## P11-04 Spark-Kafka probe; ARGS="run --run-label r1" (see docs/sources/bioguardia-telemetry.md)
	@test -n "$(ARGS)" || (echo "ARGS is required, for example ARGS=check" >&2; exit 2)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) up -d --wait postgres minio; \
	$(call medallion_step,ensure-catalog); \
	$(COMPOSE) --profile lakehouse --profile streaming run --rm -T spark /opt/odp/spark/run_spark_kafka.sh kafka_probe.py $(ARGS)

# ODP-46: the olist_synth CDC consumer (docs/architecture/cdc-stream-consumer.md).
# One instance at a time: the fixed container name makes a second start fail.
cdc-stream: trino-auth ## CDC consumer into the stream namespace; ARGS="run", "drain" or "status" (needs cdc-up)
	@test -n "$(ARGS)" || (echo "ARGS is required, for example ARGS=status" >&2; exit 2)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) up -d --wait postgres minio; \
	$(call medallion_step,ensure-catalog); \
	$(COMPOSE) --profile lakehouse --profile streaming run --rm -T --name odp-cdc-stream spark /opt/odp/spark/run_spark_kafka.sh cdc_stream.py $(ARGS)

cdc-stream-stop: ## Stop the CDC consumer; a batch cut short is replayed from the checkpoint at the next start
	docker stop odp-cdc-stream

cdc-stream-rebuild: ## Rebuild the stream tables from a new Debezium snapshot (cdc-drop, then cdc-up); the change log stays
	bash scripts/cdc_stream_rebuild.sh

# ODP-98: the telemetry stream to Bronze (docs/architecture/telemetry-bronze.md).
# The service runs 24/7 with restart: unless-stopped; the other modes run as
# one-off containers of the same service and refuse while it holds the lock.
TELEMETRY_PROFILES = --profile streaming --profile lakehouse --profile telemetry
telemetry-bronze-up: stack-names trino-auth ## Start the telemetry stream to Bronze (Kafka and the producer too)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) up -d --wait postgres minio; \
	$(call medallion_step,ensure-catalog); \
	$(COMPOSE) $(TELEMETRY_PROFILES) up -d kafka kafka-init bioguardia-telemetry telemetry-bronze

telemetry-bronze-stop: ## Stop the telemetry stream to Bronze; a batch cut short is replayed at the next start
	$(COMPOSE) $(TELEMETRY_PROFILES) stop telemetry-bronze

telemetry-bronze: trino-auth ## One telemetry_bronze mode; ARGS="status", "check", "drain" or "drain --allow-data-loss"
	@test -n "$(ARGS)" || (echo "ARGS is required, for example ARGS=status" >&2; exit 2)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) $(TELEMETRY_PROFILES) run --rm -T telemetry-bronze $(ARGS)

telemetry-bronze-drill: ## ODP-98 drills: STEP=measure|restart|crash|airflow-down|edge|all
	bash scripts/odp_98_telemetry_drill.sh $(or $(STEP),all)

# ODP-99: telemetry Silver and hourly aggregates (docs/architecture/telemetry-silver.md).
# ARGS="run", "run --full-rebuild", "run --hours FROM..TO", "check" or "status".
telemetry-silver: trino-auth ## One telemetry_silver mode; ARGS="run", "check" or "status"
	@test -n "$(ARGS)" || (echo "ARGS is required, for example ARGS=run" >&2; exit 2)
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(ensure_spark_ivy); \
	$(COMPOSE) --profile lakehouse run --rm -T spark python -m open_data_platform.streaming.telemetry_silver $(ARGS)

telemetry-silver-check: ## ODP-99 live check: STEP=run|reference|kill|rebuild|drop|calibration [DAY=YYYY-MM-DD]
	bash scripts/odp_99_telemetry_silver_check.sh $(or $(STEP),run)

# ODP-199: past UTC days through Kafka, Bronze and Silver
# (docs/architecture/telemetry-backfill.md). Seed and scale come from the shell
# or .env, so .env.example is not sourced over them.
telemetry-backfill: stack-names trino-auth ## Backfill telemetry: FROM=YYYY-MM-DD TO=YYYY-MM-DD (UTC days) [LABEL=]
	@test -n "$(FROM)" && test -n "$(TO)" || (echo "FROM and TO are required" >&2; exit 2)
	@set -e; \
	$(ensure_spark_ivy); \
	$(COMPOSE) --profile lakehouse up -d --wait postgres minio trino; \
	$(call medallion_step,ensure-catalog); \
	bash scripts/telemetry_backfill.sh "$(FROM)" "$(TO)" $(LABEL)

kafka-spark-probe-drill: ## P11-04: run, rewind, kill mid-batch, drain, check, drop (RUN_SECONDS, default 120)
	bash scripts/p11_04_kafka_probe_drill.sh $(or $(RUN_SECONDS),120)

kafka-spark-probe-trino: trino-auth ## P11-04: count the probe table through Trino
	@set -e; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(COMPOSE) --profile lakehouse up -d --wait trino; \
	$(COMPOSE) --profile lakehouse exec -T trino odp-trino --output-format TSV --execute "SELECT count(*) AS probe_rows FROM iceberg.scratch_p11_04.telemetry_probe"

runtime-build: ## Build the shared runtime image (Airflow + Spark + dbt)
	$(COMPOSE) --profile lakehouse build spark

up: stack-names ## Start PostgreSQL and MinIO
	$(COMPOSE) up -d
	$(COMPOSE) ps

airflow-up: trino-auth ## Create the Airflow log bucket and start the orchestration profile
	@set -euo pipefail; \
	set -a; \
	[ -f .env.example ] && . ./.env.example; \
	[ -f .env ] && . ./.env; \
	set +a; \
	$(COMPOSE) up -d --wait postgres minio; \
	$(UV) run python -c 'import os; from open_data_platform.object_storage import client_from_env, ensure_bucket; ensure_bucket(client_from_env(os.environ), os.environ["ODP_AIRFLOW_LOG_BUCKET"])'; \
	$(COMPOSE) --profile orchestration up -d --build --wait airflow-apiserver airflow-scheduler airflow-dag-processor

.PHONY: monitoring-auth monitoring-up monitoring-stop
monitoring-auth: ## Create the Grafana password and key if missing, outside the repository (ODP-55)
	@set -e; if [ -z "$${ODP_GRAFANA_SECRETS_DIR+set}" ] && [ -f .env ]; then set -a; . ./.env; set +a; fi; scripts/monitoring_auth.sh

# No stack-names: these services have no fixed container name. The password
# file is applied at every start, because Grafana reads the setting only when
# it creates its database.
monitoring-up: monitoring-auth ## Start Prometheus and Grafana, on this PC only (docs/architecture/monitoring.md)
	$(COMPOSE) --profile monitoring up -d --wait prometheus grafana
	$(COMPOSE) --profile monitoring exec -T grafana sh -c 'grafana cli admin reset-admin-password --password-from-stdin < /run/odp-grafana/admin.password'

monitoring-stop: ## Stop Prometheus and Grafana (keeps volumes)
	$(COMPOSE) --profile monitoring stop prometheus grafana

down: ## Stop Compose services (keeps volumes)
	$(COMPOSE) down

ps: ## Show Compose service status
	$(COMPOSE) ps

logs: ## Tail Compose logs
	$(COMPOSE) logs -f --tail=200

clean: ## Remove Python caches (does not delete Docker volumes)
	rm -rf .pytest_cache .ruff_cache
	find . -type d -name __pycache__ -not -path './.venv/*' -exec rm -rf {} + 2>/dev/null || true
