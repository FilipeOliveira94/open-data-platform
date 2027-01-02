"""The monitoring profile (ODP-55): off by default, local only, no default password."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
SERVICES = COMPOSE["services"]
MONITORING = {"grafana-auth-init", "grafana", "prometheus"}
MAKEFILE = (ROOT / "Makefile").read_text(encoding="utf-8")


def test_only_the_monitoring_services_have_the_profile() -> None:
    with_profile = {
        name
        for name, spec in SERVICES.items()
        if "monitoring" in spec.get("profiles", [])
    }
    assert with_profile == MONITORING
    for name in MONITORING:
        assert SERVICES[name]["profiles"] == ["monitoring"], name
        assert "container_name" not in SERVICES[name], name
        assert re.search(r":v?\d+\.\d+\.\d+$", SERVICES[name]["image"]), name
    for name, spec in SERVICES.items():
        if name not in MONITORING:
            assert not MONITORING & set(spec.get("depends_on", {})), name


def test_only_monitoring_targets_enable_the_profile() -> None:
    target = ""
    users = set()
    for line in MAKEFILE.splitlines():
        match = re.match(r"([a-z][\w-]*):", line)
        target = match.group(1) if match else target
        if re.search(r"--profile[ =]+['\"]?(monitoring|\*)", line):
            users.add(target)
    assert users == {"monitoring-up", "monitoring-stop"}
    assert "monitoring-up: monitoring-auth #" in MAKEFILE
    assert "monitoring-auth: #" in MAKEFILE  # no stack-names: no fixed names to free


def test_ports_listen_on_this_pc_only() -> None:
    assert SERVICES["prometheus"]["ports"] == [
        "127.0.0.1:${PROMETHEUS_PORT:-9090}:9090"
    ]
    assert SERVICES["grafana"]["ports"] == ["127.0.0.1:${GRAFANA_PORT:-3000}:3000"]


def test_grafana_takes_secrets_from_files_and_sends_nothing_out() -> None:
    env = SERVICES["grafana"]["environment"]
    assert env["GF_SECURITY_ADMIN_PASSWORD__FILE"] == "/run/odp-grafana/admin.password"
    assert env["GF_SECURITY_SECRET_KEY__FILE"] == "/run/odp-grafana/secret.key"
    assert "GF_SECURITY_ADMIN_PASSWORD" not in env
    assert env["GF_AUTH_ANONYMOUS_ENABLED"] == "false"
    off = [key for key, value in env.items() if value == "false"]
    for key in (
        "GF_ANALYTICS_REPORTING_ENABLED",
        "GF_ANALYTICS_CHECK_FOR_UPDATES",
        "GF_ANALYTICS_CHECK_FOR_PLUGIN_UPDATES",
        "GF_NEWS_NEWS_FEED_ENABLED",
        "GF_SNAPSHOTS_EXTERNAL_ENABLED",
    ):
        assert key in off
    assert env["GF_PLUGINS_PREINSTALL_DISABLED"] == "true"
    example = (ROOT / ".env.example").read_text(encoding="utf-8")
    assert not re.search(r"^(GF_\w+|GRAFANA\w*PASSWORD\w*)=", example, re.MULTILINE)


def test_grafana_reads_prometheus() -> None:
    sources = yaml.safe_load(
        (ROOT / "docker/grafana/provisioning/datasources/prometheus.yml").read_text(
            "utf-8"
        )
    )["datasources"]
    assert [(s["uid"], s["type"], s["url"]) for s in sources] == [
        ("prometheus", "prometheus", "http://prometheus:9090")
    ]


def _auth(directory: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", str(ROOT / "scripts/monitoring_auth.sh")],
        env={**os.environ, "ODP_GRAFANA_SECRETS_DIR": directory},
        capture_output=True,
        text=True,
        check=False,
    )


def test_monitoring_auth_writes_private_files_once(tmp_path: Path) -> None:
    secrets = tmp_path / "grafana"
    first = _auth(str(secrets))
    assert first.returncode == 0, first.stderr
    values = {p.name: p.read_text(encoding="utf-8") for p in secrets.iterdir()}
    assert set(values) == {"admin.password", "secret.key"}
    assert values["admin.password"] != values["secret.key"]
    for name, value in values.items():
        assert re.fullmatch(r"[0-9a-f]{48}", value), name
        assert value not in first.stdout + first.stderr
        assert (secrets / name).stat().st_mode & 0o777 == 0o600
    assert secrets.stat().st_mode & 0o777 == 0o700
    second = _auth(str(secrets))
    assert second.returncode == 0 and second.stdout == ""
    assert {p.name: p.read_text(encoding="utf-8") for p in secrets.iterdir()} == values


@pytest.mark.parametrize("directory", ["relative/dir", str(ROOT / "secrets-in-repo")])
def test_monitoring_auth_refuses_a_directory_git_could_see(directory: str) -> None:
    result = _auth(directory)
    assert result.returncode == 1
    assert not Path(directory).exists()


@pytest.mark.parametrize(
    "password", [None, "", " \n"], ids=["missing", "empty", "blank"]
)
def test_auth_init_refuses_without_a_password(
    tmp_path: Path, password: str | None
) -> None:
    source, out = tmp_path / "in", tmp_path / "out"
    source.mkdir()
    out.mkdir()
    (source / "secret.key").write_text("k", encoding="utf-8")
    if password is not None:
        (source / "admin.password").write_text(password, encoding="utf-8")
    script = (ROOT / "docker/grafana/auth-init.sh").read_text(encoding="utf-8")
    script = script.replace("/odp-auth", str(source)).replace("/out", str(out))
    result = subprocess.run(
        [shutil.which("sh") or "sh", "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert "admin.password is missing or blank" in result.stderr
    assert list(out.iterdir()) == []
