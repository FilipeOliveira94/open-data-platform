"""The on-call agent's Trino and Airflow users on real services (ODP-252).

``scripts/odp_252_access_check.sh`` starts both in a project of their own and runs
this. The users log in from the host through the published ports. Every refusal has
a control that shows the same call work for an administrator.

PYTEST_DONT_REWRITE: a rewritten assert prints the arguments of a call, and some
of them are passwords and tokens.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import pytest

from open_data_platform import trino_auth
from open_data_platform.lakehouse.medallion_build import (
    MedallionBuildError,
    TrinoQueryError,
    trino_scalar,
)
from open_data_platform.object_storage import client_from_env
from open_data_platform.oncall_access import airflow, trino

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("COMPOSE_PROJECT_NAME") != "odp-252",
        reason="it changes logins; run scripts/odp_252_access_check.sh",
    ),
]

ROOT = Path(__file__).resolve().parents[3]
SECRETS = ROOT / ".local/odp-252/oncall"
TRINO_SECRETS = ROOT / ".local/odp-252/trino"
RULES = json.loads(trino.RULES.read_text(encoding="utf-8"))["tables"]
TABLES = [f"{r['schema']}.{r['table']}" for r in RULES if r.get("user") == trino.USER]
CLOSED = [
    "silver.probe",
    "marketplace_operations.fct_operations_quality_findings",
    "bioguardia_reconciliation.fct_bioguardia_export_duplicate_keys",
]
WRITES = (
    "CREATE TABLE {}_2 (n integer)",
    "INSERT INTO {} VALUES 2",
    "UPDATE {} SET n = 2",
    "ALTER TABLE {} EXECUTE optimize",
    "DELETE FROM {}",
    "DROP TABLE {}",
)
DAG, RUN = "platform_health", f"odp-252-{int(time.time())}"
AGENT, ADMIN = airflow.USER, "airflow"
seen: set[str] = set()


def command(*args: str) -> subprocess.CompletedProcess[str]:
    """``make oncall-access``. The recipe loads .env.example, whose folders and port
    are those of the real stack, so the ones of this check go in after that."""
    ours = (
        f"ODP_ONCALL_SECRETS_DIR={SECRETS} ODP_TRINO_SECRETS_DIR={TRINO_SECRETS} "
        f"ODP_TRINO_HTTPS_HOST_PORT={os.environ['ODP_TRINO_HTTPS_HOST_PORT']}"
    )
    done = subprocess.run(
        ["make", "oncall-access", f"UV=env {ours} uv", f"ONCALL_ARGS={' '.join(args)}"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    files = (*SECRETS.glob("*.password"), password_file(AGENT))
    seen.update(path.read_text().strip() for path in files if path.exists())
    assert not any(value in done.stdout + done.stderr for value in seen)
    return done


# --- Trino ----------------------------------------------------------------


def password_file(user: str) -> Path:
    return trino_auth.password_path(TRINO_SECRETS, user)


def sql(statement: str, user: str = trino_auth.ADMIN_USER, file: Path | None = None):
    return trino_scalar(
        statement,
        {
            "ODP_TRINO_HOST": "localhost",
            "ODP_TRINO_PORT": os.environ["ODP_TRINO_HTTPS_HOST_PORT"],
            "ODP_TRINO_USER": user,
            "ODP_TRINO_PASSWORD_FILE": str(file or password_file(user)),
            "ODP_TRINO_CA_FILE": str(TRINO_SECRETS / "server/trino-cert.pem"),
            "ODP_TRINO_QUERY_TIMEOUT": "120",
        },
    )


def sql_error(statement: str) -> str:
    try:
        sql(statement, AGENT)
    except TrinoQueryError as exc:
        return exc.error_name
    return "allowed"


# --- Airflow --------------------------------------------------------------


def api(token: str, path: str, method: str = "GET", body: object = None):
    """The status and the text of one answer."""
    request = urllib.request.Request(
        f"http://127.0.0.1:{os.environ['AIRFLOW_PORT']}{path}",
        method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=60) as answer:
            return answer.status, answer.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


def login(user: str, password: str) -> tuple[int, str]:
    body = {"username": user, "password": password}
    status, text = api("", "/auth/token", "POST", body)
    return status, json.loads(text).get("access_token", "")


def agent_password() -> str:
    return (SECRETS / "airflow.password").read_text().strip()


def admin_token() -> str:
    return login(ADMIN, os.environ["AIRFLOW_ADMIN_PASSWORD"])[1]


def other_users() -> str:
    """The id, role and password hash of each user but the agent's."""
    query = (
        "SELECT u.id, username, password, active, role_id FROM ab_user u "
        "JOIN ab_user_role ON user_id = u.id "
        f"WHERE username <> '{AGENT}' ORDER BY 1, 5"
    )
    return subprocess.run(
        ["docker", "exec", "odp-252-postgres", "psql", "-U"]
        + [os.environ["POSTGRES_USER"], "-d", "airflow", "-Atc", query],
        capture_output=True,
        text=True,
        check=True,
    ).stdout


@pytest.fixture(scope="module", autouse=True)
def accounts(pytestconfig) -> Iterator[None]:
    """Small tables with the real names, one DAG run, then the two users."""
    pytestconfig.option.tbstyle = "short"  # A long one prints arguments: passwords.
    warehouse = os.environ["ODP_WAREHOUSE_BUCKET"]
    store = client_from_env(os.environ)
    if warehouse not in {b["Name"] for b in store.list_buckets()["Buckets"]}:
        store.create_bucket(Bucket=warehouse)
    for name in (*TABLES, *CLOSED):
        sql(f"CREATE SCHEMA IF NOT EXISTS iceberg.{name.split('.')[0]}")
        sql(f"CREATE TABLE IF NOT EXISTS iceberg.{name} AS SELECT 1 AS n")
    admin, deadline = admin_token(), time.monotonic() + 180
    while api(admin, f"/api/v2/dags/{DAG}")[0] != 200:  # Not read yet.
        assert time.monotonic() < deadline
        time.sleep(2)
    assert api(admin, f"/api/v2/dags/{DAG}", "PATCH", {"is_paused": False})[0] == 200
    body = {"dag_run_id": RUN, "logical_date": None}
    assert api(admin, f"/api/v2/dags/{DAG}/dagRuns", "POST", body)[0] == 200

    clients = [password_file(u) for u in (trino_auth.ADMIN_USER, trino_auth.MCP_USER)]
    before = [path.read_bytes() for path in clients], other_users()
    assert f"|{ADMIN}|" in before[1]
    done = command("--remove trino --remove airflow")  # Left by an earlier run.
    assert done.returncode == 0, done.stderr
    done = command("--rotate trino --rotate airflow")
    assert done.returncode == 0, done.stderr
    first = agent_password(), password_file(AGENT).read_bytes()
    again = command()
    assert again.returncode == 0, again.stderr
    assert first == (agent_password(), password_file(AGENT).read_bytes())
    yield
    assert before == ([path.read_bytes() for path in clients], other_users())
    for user in (trino_auth.ADMIN_USER, trino_auth.MCP_USER):
        assert sql("SELECT 1", user) == "1"


@pytest.mark.parametrize("table", TABLES)
def test_it_counts_a_finding_table_and_cannot_write_it(table) -> None:
    assert sql(f"SELECT count(*) FROM iceberg_readonly.{table}", AGENT) == "1"
    for catalog in ("iceberg_readonly", "iceberg"):
        for write in WRITES:
            statement = write.format(f"{catalog}.{table}")
            assert sql_error(statement) == "PERMISSION_DENIED", statement
    assert sql(f"SELECT sum(n) FROM iceberg.{table}") == "1"


@pytest.mark.parametrize(
    "source",
    [
        *(f"iceberg_readonly.{name}" for name in CLOSED),
        f"iceberg.{TABLES[0]}",
        'iceberg_readonly.{}."{}$files"'.format(*TABLES[0].split(".")),
        'iceberg_readonly.{}."{}$partitions"'.format(*TABLES[0].split(".")),
        "system.runtime.queries",
        "system.metadata.catalogs",
    ],
)
def test_any_other_table_is_refused(source) -> None:
    assert int(sql(f"SELECT count(*) FROM {source}")) > 0
    assert sql_error(f"SELECT count(*) FROM {source}") == "PERMISSION_DENIED"


def test_the_same_writes_work_for_odp() -> None:
    sql("DROP TABLE IF EXISTS iceberg.silver.control_2")  # Of a run that stopped.
    sql("CREATE TABLE IF NOT EXISTS iceberg.silver.control (n integer)")
    for write in (*WRITES, "DROP TABLE {}_2"):
        sql(write.format("iceberg.silver.control"))


def test_it_reads_run_and_task_states() -> None:
    token = login(AGENT, agent_password())[1]
    run = f"/api/v2/dags/{DAG}/dagRuns/{RUN}"
    for _ in range(120):
        status, text = api(token, run)
        assert status == 200
        if json.loads(text)["state"] in ("success", "failed"):
            break
        time.sleep(1)
    assert json.loads(text)["state"] == "success"
    tasks = json.loads(api(token, f"{run}/taskInstances")[1])["task_instances"]
    assert [(t["task_id"], t["state"]) for t in tasks] == [("ready", "success")]


def test_no_answer_it_can_get_holds_a_secret() -> None:
    token, admin = login(AGENT, agent_password())[1], admin_token()
    names = {"dag_id": DAG, "dag_run_id": RUN, "run_id": RUN, "task_id": "ready"}
    names |= {"map_index": "-1", "pool_name": "default_pool", "section": "database"}
    names |= {"option": "sql_alchemy_conn", "bundle_name": "dags-folder"}
    paths = json.loads(api(admin, "/openapi.json")[1])["paths"]
    reads = [p for p in paths if "get" in paths[p] and "/auth/log" not in p]
    reads += ["/ui/config", "/ui/dags", "/ui/dependencies", f"/ui/grid/runs/{DAG}"]
    text, answered = "", 0
    for path in reads:
        filled = re.sub(r"\{(\w+)\}", lambda m: names.get(m[1], "1"), path)
        status, answer = api(token, filled + ("?interval=1" * filled.endswith("/wait")))
        text += answer
        answered += status == 200
    assert answered >= 30
    assert RUN in text and "platform_health ready" in text  # Runs and the task log.
    settings = (ROOT / ".local/odp-252/settings").read_text().splitlines()
    secrets = {line.split("=", 1)[1] for line in settings} | seen
    secrets |= {p.read_text().strip() for p in TRINO_SECRETS.rglob("*password")}
    assert len(secrets) >= 9
    assert not any(value in text for value in secrets)


@pytest.mark.parametrize(
    "path",
    [f"/api/v2/{name}" for name in ("connections", "variables", "config", "eventLogs")]
    + ["/api/v2/providers", "/api/v2/plugins", "/auth/fab/v1/users"]
    + ["/auth/fab/v1/roles"],
)
def test_a_forbidden_read_is_refused(path) -> None:
    assert api(admin_token(), path)[0] == 200
    assert api(login(AGENT, agent_password())[1], path)[0] == 403


def test_every_write_is_refused() -> None:
    dag, run = f"/api/v2/dags/{DAG}", f"/api/v2/dags/{DAG}/dagRuns/{RUN}"
    clear = {"dry_run": False, "only_failed": False, "dag_run_id": RUN}
    writes = [  # In the order in which the administrator can do them.
        (dag, "PATCH", {"is_paused": True}),
        (f"{dag}/dagRuns", "POST", {"dag_run_id": f"{RUN}-2", "logical_date": None}),
        (f"{dag}/clearTaskInstances", "POST", clear),
        (f"{run}/taskInstances/ready", "PATCH", {"new_state": "success"}),
        (run, "PATCH", {"state": "success"}),
        (run, "DELETE", None),
        ("/api/v2/variables", "POST", {"key": RUN, "value": "1"}),
        ("/api/v2/pools", "POST", {"name": RUN, "slots": 1}),
        ("/api/v2/connections", "POST", {"connection_id": RUN, "conn_type": "http"}),
    ]
    token = login(AGENT, agent_password())[1]
    for path, method, body in writes:
        assert api(token, path, method, body)[0] == 403, (path, method)
    admin = admin_token()
    for path, method, body in writes:
        status, text = api(admin, path, method, body)
        assert status < 300, (path, method, text[:200])


def test_a_plain_run_takes_back_what_was_changed() -> None:
    change = {"password": "changed-by-itself", "roles": [{"name": "Op"}]}
    path = f"/auth/fab/v1/users/{AGENT}"
    assert api(admin_token(), path, "PATCH", change)[0] == 200
    assert login(AGENT, agent_password())[0] == 401
    done = command()
    assert done.returncode == 0, done.stderr
    assert login(AGENT, change["password"])[0] == 401
    status, token = login(AGENT, agent_password())
    assert status == 201
    assert api(token, "/api/v2/variables")[0] == 403


def test_rotation_ends_the_old_passwords_and_every_token(tmp_path) -> None:
    old, old_file = agent_password(), tmp_path / "password"
    old_file.write_bytes(password_file(AGENT).read_bytes())
    tokens, arguments, done = [login(AGENT, old)[1]], [""], threading.Event()

    def renew() -> None:
        """Get a token with the last one for as long as the command runs."""
        while not done.wait(0.5):
            status, text = api(tokens[-1], "/ui/auth/token", "POST", {})
            if status == 200:
                tokens.append(json.loads(text)["access_token"])
            shown = ["docker", "top", "odp-252-airflow-apiserver-1", "-eo", "pid,args"]
            arguments[0] += subprocess.run(shown, capture_output=True, text=True).stdout

    thread = threading.Thread(target=renew)
    thread.start()
    try:
        rotated = command("--rotate trino --rotate airflow")
    finally:
        done.set()
        thread.join()
    assert rotated.returncode == 0, rotated.stderr

    assert len(tokens) > 10
    refused = {api(token, "/api/v2/dags")[0] for token in (tokens[0], *tokens[-5:])}
    assert refused <= {401, 403}
    assert login(AGENT, old)[0] == 401
    status, token = login(AGENT, agent_password())
    assert (status, api(token, "/api/v2/dags")[0]) == (201, 200)
    with pytest.raises(MedallionBuildError, match="status=401"):
        sql("SELECT 1", AGENT, old_file)
    assert sql("SELECT 1", AGENT) == "1"
    assert "get_application_builder" in arguments[0]  # The script was seen.
    assert not any(value in arguments[0] for value in seen)


def test_removal_leaves_no_account_and_no_password_anywhere(tmp_path) -> None:
    last, last_file = agent_password(), tmp_path / "password"
    last_file.write_bytes(password_file(AGENT).read_bytes())
    done = command("--remove trino --remove airflow")
    assert done.returncode == 0, done.stderr

    assert not (SECRETS / "airflow.password").exists()
    assert not password_file(AGENT).exists()
    assert login(AGENT, last)[0] == 401
    with pytest.raises(MedallionBuildError, match="status=401"):
        sql("SELECT 1", AGENT, last_file)
    shown = sql(
        "SELECT array_join(array_agg(query), ' ') FROM system.runtime.queries "
        f"WHERE \"user\" = '{AGENT}'"
    )
    assert "SELECT 1" in shown
    for name in ("trino", "airflow-apiserver", "airflow-scheduler", "postgres"):
        box = "odp-252-postgres" if name == "postgres" else f"odp-252-{name}-1"
        for what in ("logs", "inspect"):
            out = subprocess.run(
                ["docker", what, box], capture_output=True, text=True, check=True
            )
            shown += out.stdout + out.stderr
    assert len(seen) >= 4
    assert not any(value in shown for value in seen)
