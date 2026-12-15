"""Compose wiring of Trino authentication (ODP-141, ADR-0030)."""

from __future__ import annotations

import os
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[3]
COMPOSE_TEXT = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
COMPOSE = yaml.safe_load(COMPOSE_TEXT)
SERVICES = COMPOSE["services"]
TRINO_DIR = ROOT / "docker/trino"
SERVER_MOUNT = "odp_trino_server_auth:/etc/trino/odp-auth:ro"
CLIENT_MOUNT = "odp_trino_client_auth:/run/odp-trino:ro"


def _properties(name: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in (TRINO_DIR / name).read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.lstrip().startswith("#"):
            key, _, value = line.partition("=")
            out[key.strip()] = value.strip()
    return out


def test_only_the_https_listener_is_published() -> None:
    ports = SERVICES["trino"]["ports"]
    assert ports == ["127.0.0.1:${ODP_TRINO_HTTPS_HOST_PORT:-8443}:8443"]
    assert "ODP_TRINO_HOST_PORT" not in COMPOSE_TEXT  # renamed: an old .env is ignored


def test_trino_refuses_user_requests_over_http() -> None:
    config = _properties("config.properties")
    assert config["http-server.authentication.type"] == "PASSWORD"
    assert config["http-server.authentication.allow-insecure-over-http"] == "false"
    assert config["http-server.https.enabled"] == "true"
    assert config["http-server.https.keystore.path"] == "/etc/trino/odp-auth/trino.pem"
    assert config["internal-communication.shared-secret"] == (
        "${ENV:ODP_TRINO_SHARED_SECRET}"
    )
    assert _properties("access-control.properties")["access-control.name"] == "file"
    assert _properties("password-authenticator.properties")["file.password-file"] == (
        "/etc/trino/odp-auth/password.db"
    )


def test_no_secret_value_in_the_trino_config_files() -> None:
    for path in sorted(TRINO_DIR.rglob("*.properties")):
        for key, value in _properties(str(path.relative_to(TRINO_DIR))).items():
            if key.endswith(".name"):
                continue  # plugin names such as password-authenticator.name=file
            if re.search(r"secret|password|key", key, re.IGNORECASE):
                assert value.startswith(("${ENV:", "/etc/trino/")), (
                    f"{path.name}: {key}"
                )


def test_the_shared_secret_is_read_from_its_file_at_start() -> None:
    trino = SERVICES["trino"]
    script = "\n".join(trino["command"])
    assert "$$(cat /etc/trino/odp-auth/shared-secret)" in script
    assert "exec /usr/lib/trino/bin/launcher run" in script
    assert "ODP_TRINO_SHARED_SECRET" not in trino.get("environment", {})
    assert trino["depends_on"]["trino-auth-init"] == {
        "condition": "service_completed_successfully"
    }


def test_trino_mounts_the_server_secrets_and_the_rules() -> None:
    volumes = SERVICES["trino"]["volumes"]
    assert SERVER_MOUNT in volumes
    assert "./docker/trino/rules.json:/etc/trino/rules.json:ro" in volumes
    assert "./docker/trino/odp-trino.sh:/usr/local/bin/odp-trino:ro" in volumes
    assert CLIENT_MOUNT not in volumes


def test_init_copies_server_and_odp_secrets_only() -> None:
    init = SERVICES["trino-auth-init"]
    binds = [v for v in init["volumes"] if isinstance(v, dict)]
    assert [b["target"] for b in binds] == ["/odp-auth/server", "/odp-auth/odp"]
    for bind in binds:
        assert bind["read_only"] is True
        assert bind["bind"]["create_host_path"] is False
        assert bind["source"].startswith(
            "${ODP_TRINO_SECRETS_DIR:-${HOME}/.config/odp/trino}/"
        )
    # The MCP client's password never enters a container.
    code = [
        line for line in COMPOSE_TEXT.splitlines() if not line.lstrip().startswith("#")
    ]
    assert not [line for line in code if "governed-metrics-mcp" in line]


def test_trino_clients_mount_the_odp_secrets_and_wait_for_them() -> None:
    assert CLIENT_MOUNT in SERVICES["spark"]["volumes"]
    assert SERVER_MOUNT not in SERVICES["spark"]["volumes"]
    assert SERVICES["spark"]["depends_on"]["trino-auth-init"]["condition"] == (
        "service_completed_successfully"
    )
    scheduler = SERVICES["airflow-scheduler"]
    assert CLIENT_MOUNT in scheduler["volumes"]
    assert scheduler["depends_on"]["trino-auth-init"]["condition"] == (
        "service_completed_successfully"
    )


def test_clients_get_paths_not_values() -> None:
    env = SERVICES["spark"]["environment"]
    assert env["ODP_TRINO_PORT"] == "8443"
    assert env["ODP_TRINO_USER"] == "odp"
    assert env["ODP_TRINO_PASSWORD_FILE"] == "/run/odp-trino/odp.password"
    assert env["ODP_TRINO_CA_FILE"] == "/run/odp-trino/trino-cert.pem"
    assert "DBT_ENV_SECRET" not in COMPOSE_TEXT
    assert not re.search(r"ODP_TRINO_PASSWORD\s*:", COMPOSE_TEXT)


def test_every_cli_call_authenticates_through_the_wrapper() -> None:
    plain = re.compile(r"exec -T trino trino\b|\"trino\",\s*\n\s*\"trino\",")
    offenders = []
    for path in [ROOT / "Makefile", *sorted((ROOT / "scripts").rglob("*"))]:
        if path.is_file() and path.suffix in {"", ".sh", ".py"}:
            if plain.search(path.read_text(encoding="utf-8")):
                offenders.append(str(path.relative_to(ROOT)))
    assert offenders == []


def test_wrapper_keeps_the_password_out_of_argv() -> None:
    wrapper = (TRINO_DIR / "odp-trino.sh").read_text(encoding="utf-8")
    assert 'TRINO_PASSWORD="$(cat /etc/trino/odp-auth/odp.password)"' in wrapper
    assert "--server https://localhost:8443" in wrapper
    assert "--truststore-path /etc/trino/odp-auth/trino-cert.pem" in wrapper
    assert "--insecure" not in wrapper
    for name in ("odp-trino.sh", "auth-init.sh"):
        assert os.access(TRINO_DIR / name, os.X_OK), name
