"""Publishing dbt manifests per Gold build (ODP-139). No Compose services.

The fixture is a trimmed ``manifest.json`` and the ``semantic_manifest.json``
that ``dbt parse`` 1.12.6 wrote in the runtime image for this project.
"""

from __future__ import annotations

import hashlib
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fake_s3 import FakeS3

from open_data_platform.lakehouse import dbt_artifacts, medallion_build, refresh
from open_data_platform.lakehouse.dbt_artifacts import ArtifactPublishError
from open_data_platform.lakehouse.medallion_build import MedallionBuildError
from open_data_platform.lakehouse.promotion_registry import (
    GOLD,
    SILVER,
    InMemoryPromotionRegistry,
)

FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "dbt_artifacts"
BUCKET = "odp-dbt-artifacts"
NOW = datetime(2026, 12, 9, 10, 15, 0, tzinfo=UTC)
PLANTED_SECRET = "planted-trino-password-7f3a"
PLANTED_CUSTOM = "planted-custom-env-91bd"
PLANTED_ROW = "planted-row-value-rua-das-flores-123"
UNIT_TEST_ROW = "sao paulo"  # a real fixture value of dim_customers' unit test
REPO = Path(__file__).resolve().parents[3]


@pytest.fixture(autouse=True)
def _gold_selection_inputs(monkeypatch: pytest.MonkeyPatch) -> None:
    """dbt-build reads the repo's dbt sources and asks Trino about gold_shared."""
    monkeypatch.setattr(medallion_build, "DEFAULT_REPO", str(REPO))
    monkeypatch.setattr(medallion_build, "gold_static_missing", lambda _env: False)
    monkeypatch.setattr(medallion_build, "telemetry_checked", lambda _env: True)
    monkeypatch.setattr(medallion_build, "telemetry_mart_tables", lambda _env: "ready")


def _target(tmp_path: Path, *, plant: bool = True) -> Path:
    """Copy the fixture to ``tmp_path/dbt-target`` with planted values."""
    target = tmp_path / "dbt-target"
    target.mkdir(parents=True, exist_ok=True)
    shutil.copy(FIXTURE / "semantic_manifest.json", target)
    doc = json.loads((FIXTURE / "manifest.json").read_text(encoding="utf-8"))
    if plant:
        doc["metadata"]["env"] = {"PLANT": PLANTED_CUSTOM}
        unit = next(iter(doc["unit_tests"].values()))
        unit["given"][0]["rows"][0]["customer_city"] = PLANTED_ROW
        doc["disabled"] = {
            "unit_test.open_data_platform.x.disabled_case": [
                {
                    "resource_type": "unit_test",
                    "given": [{"rows": [{"c": PLANTED_ROW}]}],
                }
            ],
            "model.open_data_platform.old_model": [{"resource_type": "model"}],
        }
    (target / "manifest.json").write_text(json.dumps(doc), encoding="utf-8")
    return target


def _env() -> dict[str, str]:
    return {
        "ODP_TRINO_PASSWORD": PLANTED_SECRET,
        "DBT_ENV_CUSTOM_ENV_PLANT": PLANTED_CUSTOM,
        "POSTGRES_PASSWORD": "odp",  # shorter than the scan minimum
    }


def _published(store: FakeS3) -> dict[str, bytes]:
    return {
        key: item["Body"]  # type: ignore[misc]
        for (bucket, key), item in store.objects.items()
        if bucket == BUCKET
    }


def test_planted_values_are_in_the_dbt_output_but_not_published(
    tmp_path: Path,
) -> None:
    target = _target(tmp_path)
    raw = (target / "manifest.json").read_text(encoding="utf-8")
    # Positive controls: dbt's own output carries each planted value.
    for value in (PLANTED_CUSTOM, PLANTED_ROW, UNIT_TEST_ROW):
        assert value in raw

    store = FakeS3()
    dbt_artifacts.publish(store, BUCKET, target, "manual__r1", _env(), NOW)

    published = _published(store)
    assert len(published) == 6
    for key, body in published.items():
        text = body.decode()
        for value in (PLANTED_SECRET, PLANTED_CUSTOM, PLANTED_ROW, UNIT_TEST_ROW):
            assert value not in text, key
    manifest = json.loads(published["latest/manifest.json"])
    # The schema keeps every top-level key; only values are emptied.
    fixture_keys = json.loads((FIXTURE / "manifest.json").read_text()).keys()
    assert manifest.keys() == fixture_keys
    assert manifest["metadata"]["env"] == {}
    assert manifest["unit_tests"] == {}
    assert list(manifest["disabled"]) == ["model.open_data_platform.old_model"]
    assert "model.open_data_platform.dim_customers" in manifest["nodes"]
    assert manifest["parent_map"]["model.open_data_platform.dim_customers"]


def test_a_secret_left_in_a_kept_field_stops_the_publish(tmp_path: Path) -> None:
    target = _target(tmp_path)
    doc = json.loads((target / "manifest.json").read_text())
    node = doc["nodes"]["model.open_data_platform.dim_customers"]
    node["config"]["meta"] = {"dsn": f"trino://odp:{PLANTED_SECRET}@trino"}
    (target / "manifest.json").write_text(json.dumps(doc))
    store = FakeS3()
    with pytest.raises(ArtifactPublishError) as caught:
        dbt_artifacts.publish(store, BUCKET, target, "r1", _env(), NOW)
    assert "ODP_TRINO_PASSWORD" in str(caught.value)
    assert PLANTED_SECRET not in str(caught.value)
    assert _published(store) == {}


def test_a_json_escaped_secret_is_found(tmp_path: Path) -> None:
    secret = 'quote"and\\slash-secret'
    with pytest.raises(ArtifactPublishError, match="ODP_X_SECRET"):
        dbt_artifacts.assert_clean(
            "manifest.json",
            json.dumps({"v": secret}).encode(),
            {"ODP_X_SECRET": secret},
        )


def test_secret_names() -> None:
    env = {
        "MINIO_ROOT_USER": "minio-access-key",
        "MINIO_ROOT_PASSWORD": "minio-password",
        "AIRFLOW__CORE__FERNET_KEY": "fernet-key-value",
        "KAGGLE_KEY": "kaggle-key-value",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "postgresql://u:p@h/db",
        "DBT_ENV_SECRET_TOKEN": "dbt-secret-value",
        "ODP_WAREHOUSE_BUCKET": "odp-warehouse",
        "ODP_TRINO_USER": "odp-trino-user",
        "POSTGRES_PASSWORD": "odp",
    }
    assert set(dbt_artifacts.secret_values(env)) == {
        "MINIO_ROOT_USER",
        "MINIO_ROOT_PASSWORD",
        "AIRFLOW__CORE__FERNET_KEY",
        "KAGGLE_KEY",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
        "DBT_ENV_SECRET_TOKEN",
    }


def test_layout_order_and_run_file(tmp_path: Path) -> None:
    store = FakeS3()
    result = dbt_artifacts.publish(
        store, BUCKET, _target(tmp_path), "manual__r1", _env(), NOW
    )
    prefix = "runs/20261209T101500Z__manual__r1/"
    assert result.run_prefix == prefix
    assert result.keys == (
        prefix + "manifest.json",
        prefix + "semantic_manifest.json",
        prefix + "run.json",
        "latest/manifest.json",
        "latest/semantic_manifest.json",
        "latest/run.json",
    )
    published = _published(store)
    run = json.loads(published["latest/run.json"])
    assert run["run_prefix"] == prefix
    assert run["run_label"] == "manual__r1"
    assert run["dbt_version"] == "1.12.6"
    for name in ("manifest.json", "semantic_manifest.json"):
        body = published["latest/" + name]
        assert body == published[prefix + name]
        assert run["files"][name]["bytes"] == len(body)
        assert run["files"][name]["sha256"] == hashlib.sha256(body).hexdigest()
    assert published[prefix + "run.json"] == published["latest/run.json"]
    # Before ODP-140 the semantic manifest has no metrics; it is still published.
    assert json.loads(published["latest/semantic_manifest.json"])["metrics"] == []


class _FailingS3(FakeS3):
    def __init__(self, fail_on: str) -> None:
        super().__init__()
        self.fail_on = fail_on
        self.puts: list[str] = []

    def put_object(self, **kwargs: object) -> None:
        if str(kwargs["Key"]).endswith(self.fail_on):
            raise ConnectionError("simulated MinIO failure")
        self.puts.append(str(kwargs["Key"]))
        super().put_object(**kwargs)


def _seed_previous(store: FakeS3, tmp_path: Path) -> bytes:
    earlier = datetime(2026, 12, 8, tzinfo=UTC)
    dbt_artifacts.publish(
        store, BUCKET, _target(tmp_path / "prev"), "prev", {}, earlier
    )
    return _published(store)["latest/run.json"]


@pytest.mark.parametrize(
    "fail_on",
    [
        "__r2/semantic_manifest.json",  # a per-run write: latest is not touched
        "latest/semantic_manifest.json",  # mid-latest: run.json stays on prev
    ],
)
def test_a_partial_publish_leaves_latest_run_on_the_previous_build(
    tmp_path: Path, fail_on: str
) -> None:
    store = _FailingS3(fail_on="\0never")
    previous = _seed_previous(store, tmp_path)
    store.puts.clear()
    store.fail_on = fail_on
    with pytest.raises(ConnectionError):
        dbt_artifacts.publish(store, BUCKET, _target(tmp_path / "new"), "r2", {}, NOW)
    assert _published(store)["latest/run.json"] == previous
    assert json.loads(previous)["run_label"] == "prev"
    assert "latest/run.json" not in store.puts
    if fail_on.startswith("__r2"):
        assert not any(key.startswith("latest/") for key in store.puts)


def test_missing_semantic_manifest_publishes_nothing(tmp_path: Path) -> None:
    target = _target(tmp_path)
    (target / "semantic_manifest.json").unlink()
    store = FakeS3()
    with pytest.raises(ArtifactPublishError, match="semantic_manifest.json"):
        dbt_artifacts.publish(store, BUCKET, target, "r1", {}, NOW)
    assert _published(store) == {}


def _publish_runs(store: FakeS3, tmp_path: Path, count: int) -> list[str]:
    target = _target(tmp_path)
    return [
        dbt_artifacts.publish(
            store,
            BUCKET,
            target,
            f"r{i:02d}",
            {},
            datetime(2026, 12, 1 + i % 28, i, tzinfo=UTC),
        ).run_prefix
        for i in range(count)
    ]


def test_prune_keeps_the_newest_runs(tmp_path: Path) -> None:
    store = FakeS3()
    prefixes = sorted(_publish_runs(store, tmp_path, 23))
    result = dbt_artifacts.prune_runs(store, BUCKET, keep=20)
    assert result.deleted == tuple(sorted(prefixes[:3], reverse=True))
    assert result.kept == 20
    remaining = {k.split("/")[1] for k in _published(store) if k.startswith("runs/")}
    assert len(remaining) == 20
    assert all(not k.startswith(prefixes[0]) for k in _published(store))
    assert "latest/run.json" in _published(store)


def test_prune_deletes_run_json_last(tmp_path: Path) -> None:
    deleted: list[str] = []

    class _Recording(FakeS3):
        def delete_object(self, *, Bucket: str, Key: str) -> None:
            deleted.append(Key)
            super().delete_object(Bucket=Bucket, Key=Key)

    store = _Recording()
    _publish_runs(store, tmp_path, 2)
    dbt_artifacts.prune_runs(store, BUCKET, keep=1)
    assert len(deleted) == 3
    assert deleted[-1].endswith("/run.json")


def test_prune_never_deletes_the_run_latest_names(tmp_path: Path) -> None:
    store = FakeS3()
    target = _target(tmp_path)
    old = dbt_artifacts.publish(
        store, BUCKET, target, "old", {}, datetime(2026, 1, 1, tzinfo=UTC)
    ).run_prefix
    latest_body = _published(store)["latest/run.json"]
    for i in range(3):
        dbt_artifacts.publish(
            store, BUCKET, target, f"n{i}", {}, datetime(2026, 2, 1 + i, tzinfo=UTC)
        )
    # A newer run that never reached latest (latest restored to "old").
    store.put_object(Bucket=BUCKET, Key="latest/run.json", Body=latest_body)
    result = dbt_artifacts.prune_runs(store, BUCKET, keep=1)
    assert old not in result.deleted
    assert any(k.startswith(old) for k in _published(store))
    assert len(result.deleted) == 2


def test_keep_runs_setting() -> None:
    assert dbt_artifacts.keep_runs({}) == 30
    assert dbt_artifacts.keep_runs({"ODP_DBT_ARTIFACT_KEEP_RUNS": "5"}) == 5
    for bad in ("0", "-1", "x", "1.5"):
        with pytest.raises(ArtifactPublishError, match="positive integer"):
            dbt_artifacts.keep_runs({"ODP_DBT_ARTIFACT_KEEP_RUNS": bad})


# --- the dbt-build step -----------------------------------------------------


class _Dbt:
    """Fake dbt process: exits with ``status``; writes no file itself."""

    def __init__(self, status: int = 0) -> None:
        self.status = status
        self.calls = 0

    def __call__(self, command, env) -> int:
        del command, env
        self.calls += 1
        return self.status


def _pending_gold() -> InMemoryPromotionRegistry:
    registry = InMemoryPromotionRegistry()
    # A dataset a Gold model reads, so dbt-build selects and builds (ODP-147).
    registry.complete(
        SILVER, ("demo_storefront", "clickstream"), None, run_label="s", mark_next=GOLD
    )
    for dataset, check in registry.open_checks(SILVER).items():
        registry.record_check(
            SILVER, dataset, check.marked_at, passed=True, run_label="s"
        )
    return registry


def _step_env() -> dict[str, str]:
    return {**_env(), "ODP_DBT_ARTIFACTS_BUCKET": BUCKET}


def test_a_failed_build_publishes_nothing_and_keeps_latest(tmp_path: Path) -> None:
    store = FakeS3()
    previous = _seed_previous(store, tmp_path)
    before = dict(_published(store))
    registry = _pending_gold()
    work = tmp_path / "failed_run"
    _target(work)  # dbt wrote the files, then a model failed
    with pytest.raises(MedallionBuildError, match="exited with status 1"):
        medallion_build.run_step(
            "dbt-build",
            work,
            _step_env(),
            _Dbt(1),
            registry=registry,
            artifact_client=store,
        )
    assert _published(store) == before
    assert _published(store)["latest/run.json"] == previous
    assert refresh.gold_marks(registry)


def test_a_successful_build_publishes_then_completes_gold(tmp_path: Path) -> None:
    store = FakeS3()
    registry = _pending_gold()
    work = tmp_path / "good_run"
    _target(work)
    assert medallion_build.run_step(
        "dbt-build", work, _step_env(), _Dbt(), registry=registry, artifact_client=store
    )
    run = json.loads(_published(store)["latest/run.json"])
    assert run["run_label"] == "good_run"
    assert not refresh.gold_marks(registry)


def test_a_publish_failure_fails_the_step_and_keeps_gold_pending(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    registry = _pending_gold()
    work = tmp_path / "leaky_run"
    target = _target(work)
    doc = json.loads((target / "manifest.json").read_text())
    doc["nodes"]["model.open_data_platform.dim_customers"]["description"] = (
        PLANTED_SECRET
    )
    (target / "manifest.json").write_text(json.dumps(doc))
    store = FakeS3()
    with pytest.raises(MedallionBuildError, match="ODP_TRINO_PASSWORD") as caught:
        medallion_build.run_step(
            "dbt-build",
            work,
            _step_env(),
            _Dbt(),
            registry=registry,
            artifact_client=store,
        )
    assert PLANTED_SECRET not in str(caught.value)
    out = capsys.readouterr()
    assert PLANTED_SECRET not in out.out + out.err
    assert _published(store) == {}
    assert refresh.gold_marks(registry)


def test_the_step_refuses_without_a_bucket(tmp_path: Path) -> None:
    registry = _pending_gold()
    work = tmp_path / "r"
    _target(work)
    with pytest.raises(MedallionBuildError, match="ODP_DBT_ARTIFACTS_BUCKET"):
        medallion_build.run_step(
            "dbt-build",
            work,
            _env(),
            _Dbt(),
            registry=registry,
            artifact_client=FakeS3(),
        )
    assert refresh.gold_marks(registry)


class _ListFails(FakeS3):
    def list_objects_v2(self, **kwargs: object) -> dict[str, object]:
        raise ConnectionError("simulated list failure")


def test_a_prune_failure_warns_and_gold_stays_built(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    registry = _pending_gold()
    work = tmp_path / "r"
    _target(work)
    store = _ListFails()
    assert medallion_build.run_step(
        "dbt-build", work, _step_env(), _Dbt(), registry=registry, artifact_client=store
    )
    assert (
        "pruning dbt artifact runs failed (ConnectionError)" in capsys.readouterr().err
    )
    assert "latest/run.json" in _published(store)
    assert not refresh.gold_marks(registry)
