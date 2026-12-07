"""Debezium Connect on the shared Kafka broker (ODP-44). No Compose services needed."""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[3]
COMPOSE = ROOT / "docker-compose.yml"
CONNECTOR = ROOT / "docker" / "debezium" / "olist-synth-connector.json"
TOPICS_SCRIPT = ROOT / "docker" / "kafka" / "create-topics.sh"
ENV_EXAMPLE = ROOT / ".env.example"
CONTRACTS = ROOT / "config" / "contracts" / "olist_synth_cdc"

SECRET_VARS = (
    "POSTGRES_PASSWORD",
    "ODP_CDC_PASSWORD",
    "ODP_SOURCE_READER_PASSWORD",
    "MINIO_ROOT_PASSWORD",
)


def _services() -> dict[str, dict]:
    return yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))["services"]


def _connector() -> dict[str, str]:
    loaded = json.loads(CONNECTOR.read_text(encoding="utf-8"))
    assert all(isinstance(value, str) for value in loaded.values())
    return loaded


def _env_example() -> dict[str, str]:
    values: dict[str, str] = {}
    for line in ENV_EXAMPLE.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip()
    return values


def _topics_script() -> str:
    return TOPICS_SCRIPT.read_text(encoding="utf-8")


def test_worker_image_is_pinned_by_digest() -> None:
    services = _services()
    for name in ("debezium", "debezium-init"):
        image = services[name]["image"]
        assert re.fullmatch(
            r"quay\.io/debezium/connect:\d+\.\d+\.\d+\.Final@sha256:[0-9a-f]{64}", image
        ), name
    assert services["debezium"]["image"] == services["debezium-init"]["image"]


def test_worker_uses_the_shared_broker_without_host_port() -> None:
    worker = _services()["debezium"]
    assert worker["environment"]["BOOTSTRAP_SERVERS"] == "kafka:9092"
    # The re-send window after a crash, and how soon the slot releases WAL.
    assert int(worker["environment"]["OFFSET_FLUSH_INTERVAL_MS"]) <= 10000
    assert "ports" not in worker
    assert not any(
        name.startswith("kafka") and name not in {"kafka", "kafka-init"}
        for name in _services()
    )


def test_cdc_services_are_profiled_and_ordered() -> None:
    services = _services()
    worker = services["debezium"]
    assert worker["profiles"] == ["cdc"]
    assert worker["depends_on"] == {
        "kafka": {"condition": "service_healthy"},
        "kafka-init": {"condition": "service_completed_successfully"},
        "postgres": {"condition": "service_healthy"},
    }
    assert "healthcheck" in worker
    init = services["debezium-init"]
    assert init["profiles"] == ["cdc"]
    assert init["depends_on"] == {"debezium": {"condition": "service_healthy"}}


def test_cdc_password_reaches_only_the_worker_by_reference() -> None:
    services = _services()
    holders = {
        name
        for name, spec in services.items()
        if "ODP_CDC_PASSWORD" in json.dumps(spec.get("environment", {}))
    }
    # airflow-init runs setup-roles (ODP-43); the worker resolves the password.
    assert holders == {"airflow-init", "debezium"}
    assert services["debezium"]["environment"]["ODP_CDC_PASSWORD"].startswith(
        "${ODP_CDC_PASSWORD"
    )
    for name in ("debezium", "debezium-init"):
        for field in ("command", "entrypoint"):
            assert "PASSWORD" not in json.dumps(services[name].get(field, "")), name


def test_env_config_provider_allowlist_is_narrow() -> None:
    env = _services()["debezium"]["environment"]
    assert env["CONNECT_CONFIG_PROVIDERS"] == "env"
    assert (
        env["CONNECT_CONFIG_PROVIDERS_ENV_CLASS"]
        == "org.apache.kafka.common.config.provider.EnvVarConfigProvider"
    )
    pattern = env["CONNECT_CONFIG_PROVIDERS_ENV_PARAM_ALLOWLIST_PATTERN"]
    allowed = {"ODP_CDC_USER", "ODP_CDC_PASSWORD", "POSTGRES_DB"}
    for name in allowed:
        assert re.fullmatch(pattern, name), name
    for name in (
        "POSTGRES_PASSWORD",
        "MINIO_ROOT_PASSWORD",
        "PATH",
        "ODP_CDC_PASSWORD_X",
    ):
        assert not re.fullmatch(pattern, name), name
    assert env["CONNECT_TOPIC_CREATION_ENABLE"] == "false"


def test_connector_reads_secrets_through_the_provider_only() -> None:
    connector = _connector()
    assert connector["database.password"] == "${env:ODP_CDC_PASSWORD}"
    assert connector["database.user"] == "${env:ODP_CDC_USER}"
    assert connector["database.dbname"] == "${env:POSTGRES_DB}"
    example = _env_example()
    for var in SECRET_VARS:
        secret = example[var]
        assert secret, var
        for key, value in connector.items():
            # Short placeholders such as "odp" are also name prefixes:
            # compare whole values.
            assert value != secret, (var, key)
            if len(secret) >= 8:
                assert secret not in value, (var, key)


def test_connector_uses_the_odp_43_slot_and_publication() -> None:
    connector = _connector()
    assert (
        connector["connector.class"]
        == "io.debezium.connector.postgresql.PostgresConnector"
    )
    assert connector["plugin.name"] == "pgoutput"
    assert connector["slot.name"] == "odp_cdc_olist_synth"
    assert connector["publication.name"] == "odp_cdc_olist_synth"
    assert connector["publication.autocreate.mode"] == "disabled"
    assert connector["schema.include.list"] == "olist_synth"
    assert connector["topic.prefix"] == "odp.cdc"
    assert connector["snapshot.mode"] == "initial"
    assert connector["tombstones.on.delete"] == "true"
    assert connector["tasks.max"] == "1"


def test_heartbeat_query_emits_a_captured_message_without_table_writes() -> None:
    # Heartbeats alone do not move the slot while only other databases write
    # WAL; a captured logical decoding message does (ODP-44 live check).
    connector = _connector()
    assert int(connector["heartbeat.interval.ms"]) > 0
    query = connector["heartbeat.action.query"]
    prefix = connector["message.prefix.include.list"]
    assert re.fullmatch(
        r"SELECT pg_logical_emit_message\(false, "
        rf"'{re.escape(prefix)}', now\(\)::text\)",
        query,
    )
    assert not re.search(r"\b(INSERT|UPDATE|DELETE|CREATE)\b", query, re.IGNORECASE)
    assert "message.prefix.exclude.list" not in connector
    assert re.search(r"^topic odp\.cdc\.message 1 ", _topics_script(), re.MULTILINE)


def test_every_contract_table_has_a_data_topic() -> None:
    script = _topics_script()
    tables = sorted(path.stem for path in CONTRACTS.glob("*.yaml"))
    assert tables == ["customers", "order_items", "orders", "sellers"]
    for table in tables:
        assert re.search(
            rf"^topic odp\.cdc\.olist_synth\.{table} 1 ", script, re.MULTILINE
        ), table


def test_event_encoding_and_truncate_follow_the_event_schema() -> None:
    # ODP-45, docs/architecture/cdc-event-schema.md: numeric(12,2) as "12.34"
    # (the default, precise, writes base64 bytes without the scale), and a
    # TRUNCATE published as an op "t" event instead of skipped.
    connector = _connector()
    assert connector["decimal.handling.mode"] == "string"
    assert connector["skipped.operations"] == "none"
    assert "time.precision.mode" not in connector
    assert "message.key.columns" not in connector


def test_table_topics_keep_one_partition_and_time_retention() -> None:
    # Commit order per table rests on one partition, null-key "t" events
    # included. Replay is a new snapshot, not compaction (ODP-45).
    script = _topics_script()
    for table in ("sellers", "customers", "orders", "order_items"):
        name = re.escape(f"odp.cdc.olist_synth.{table}")
        lines = re.findall(rf"^\S+ {name} .*$", script, re.MULTILINE)
        assert len(lines) == 1, table
        assert lines[0].startswith("topic "), table
        assert re.fullmatch(rf"topic {name} 1 \d+", lines[0]), table


def test_heartbeat_and_connect_internal_topics_are_created() -> None:
    script = _topics_script()
    assert re.search(r"^topic __debezium-heartbeat\.odp\.cdc 1 ", script, re.MULTILINE)
    env = _services()["debezium"]["environment"]
    for key in ("CONFIG_STORAGE_TOPIC", "OFFSET_STORAGE_TOPIC", "STATUS_STORAGE_TOPIC"):
        topic = env[key]
        assert re.search(rf"^compacted {re.escape(topic)} 1$", script, re.MULTILINE), (
            key
        )
    assert "cleanup.policy=compact" in script
