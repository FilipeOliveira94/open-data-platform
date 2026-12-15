"""Unit tests for quarantine staging (no MinIO / Spark / PostgreSQL).

ODP-148: a run reads only new and replaced sidecars, deletes the findings of
removed ones, and writes everything in one commit; the registry is written
after Spark commits.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest
from fake_s3 import FakeS3

from open_data_platform.lakehouse import medallion_build, refresh
from open_data_platform.lakehouse.medallion_build import MedallionBuildError
from open_data_platform.lakehouse.promotion_registry import (
    GOLD,
    SILVER,
    InMemoryPromotionRegistry,
)
from open_data_platform.lakehouse.quarantine_stage import (
    LINE_COLUMN,
    ListedSidecar,
    QuarantineFindingRow,
    QuarantineStageError,
    StageIO,
    encode_findings_jsonl,
    parse_finding_line,
    parse_quarantine_key,
    plan_staging,
    prepare_staging,
    render_load_sql,
    render_merge_sql,
    silver_actions,
    staging_key,
)
from open_data_platform.lakehouse.quarantine_state import (
    InMemoryQuarantineState,
    StagedSidecar,
)

ROOT = Path(__file__).resolve().parents[3]
RAW = "odp-raw"
WH = "odp-warehouse"
_SECRET = "cust-secret-42"
_CITY = "Campinas"
ACTIONS = {
    ("olist_synth_cdc", "orders"): "excluded",
    ("olist_brazilian_ecommerce", "order_reviews"): "flagged",
}
ORDERS = (
    "quarantine/olist_synth_cdc/orders/dt=2026-12-01/"
    "execution_id=run-001/orders.json.jsonl"
)
ORDERS_2 = (
    "quarantine/olist_synth_cdc/orders/dt=2026-12-02/"
    "execution_id=run-002/orders.json.jsonl"
)
REVIEWS = (
    "quarantine/olist_brazilian_ecommerce/order_reviews/dt=2026-12-01/"
    "execution_id=2026-12-01T00:00:00+00:00/order_reviews.csv.jsonl"
)
BIOGUARDIA = (
    "quarantine/bioguardia_ops/devices/dt=2026-12-01/"
    "execution_id=run-001/devices.csv.jsonl"
)
FULL_COLUMNS = ("source_id", "quarantine_object_key", LINE_COLUMN)


def _finding(index: int, customer: str = "c1") -> bytes:
    return (
        f'{{"record_index":{index},"reason":"null_violation","field":"customer_city",'
        f'"primary_key":{{"customer_id":"{customer}"}},'
        f'"record":{{"customer_id":"{customer}","customer_city":"{_CITY}"}}}}\n'
    ).encode()


def _store(objects: Mapping[str, bytes]) -> FakeS3:
    store = FakeS3()
    for key, body in objects.items():
        store.put_object(Bucket=RAW, Key=key, Body=body)
    store.calls.clear()
    return store


def _etag(store: FakeS3, key: str) -> str:
    listed = store.list_objects_v2(Bucket=RAW, Prefix=key)["Contents"]
    return str(listed[0]["ETag"]).strip('"')  # type: ignore[index]


def _registered(store: FakeS3, key: str, count: int, action: str) -> StagedSidecar:
    source_id, dataset = parse_quarantine_key(key)
    return StagedSidecar(
        key=key,
        etag=_etag(store, key),
        source_id=source_id,
        dataset=dataset,
        silver_action=action,
        finding_count=count,
    )


def _io(
    store: FakeS3,
    state: InMemoryQuarantineState,
    columns: tuple[str, ...] | None = FULL_COLUMNS,
) -> StageIO:
    return StageIO(client=store, state=state, table_columns=lambda: columns)  # type: ignore[arg-type]


def _prepare(io: StageIO, *, full_rebuild: bool = False, run_label: str = "r1"):
    return prepare_staging(
        io,
        raw_bucket=RAW,
        warehouse_bucket=WH,
        run_label=run_label,
        full_rebuild=full_rebuild,
        actions=ACTIONS,
    )


def _gets(store: FakeS3) -> list[str]:
    return [
        key for op, bucket, key in store.calls if op == "get_object" and bucket == RAW
    ]


# --- parsing (unchanged behaviour) -----------------------------------------


def test_parse_quarantine_key() -> None:
    assert parse_quarantine_key(ORDERS) == ("olist_synth_cdc", "orders")


def test_parse_quarantine_key_rejects_bad_shape() -> None:
    with pytest.raises(QuarantineStageError, match="unexpected quarantine key"):
        parse_quarantine_key("raw/olist_brazilian_ecommerce/orders/x.jsonl")


def test_parse_finding_line() -> None:
    line = (
        '{"record_index":3,"reason":"null_violation","field":"order_id",'
        '"primary_key":{"order_id":null},"record":{"order_id":null}}'
    )
    row = parse_finding_line(
        line,
        source_id="olist_brazilian_ecommerce",
        dataset="orders",
        object_key="quarantine/olist_brazilian_ecommerce/orders/x.jsonl",
        sidecar_line=7,
    )
    assert row.source_dataset == "olist_brazilian_ecommerce.orders"
    assert row.reason == "null_violation"
    assert row.field == "order_id"
    assert row.record_index == 3
    assert row.sidecar_line == 7
    assert "order_id" in row.business_key


# --- plan: decided from the listing alone ----------------------------------


def _listed(*items: tuple[str, str]) -> tuple[ListedSidecar, ...]:
    return tuple(ListedSidecar(key=key, etag=etag) for key, etag in items)


def _staged(key: str, etag: str, action: str, count: int) -> StagedSidecar:
    source_id, dataset = parse_quarantine_key(key)
    return StagedSidecar(key, etag, source_id, dataset, action, count)


def test_plan_classifies_new_unchanged_replaced_and_removed() -> None:
    registered = {
        ORDERS: _staged(ORDERS, "e1", "excluded", 3),
        REVIEWS: _staged(REVIEWS, "e2", "flagged", 2),
        ORDERS_2: _staged(ORDERS_2, "e3", "excluded", 4),
    }
    gone = ORDERS_2.replace("run-002", "run-009")
    registered[gone] = _staged(gone, "e9", "excluded", 5)
    listed = _listed(
        (ORDERS, "e1"),  # unchanged
        (REVIEWS, "e2-new"),  # replaced: new ETag
        (ORDERS_2, "e3"),  # replaced: contract now flags
        (ORDERS_2.replace("run-002", "run-003"), "e4"),  # new
    )
    actions = {**ACTIONS}
    plan = plan_staging(listed, registered, actions, full=False)
    assert plan.new == (ORDERS_2.replace("run-002", "run-003"),)
    assert plan.replaced == (REVIEWS,)
    assert plan.removed == (gone,)
    assert ORDERS_2 not in plan.replaced  # same action, same ETag: unchanged
    assert plan.kept_findings == 3 + 4

    actions[("olist_synth_cdc", "orders")] = "flagged"
    plan = plan_staging(listed, registered, actions, full=False)
    assert set(plan.replaced) == {REVIEWS, ORDERS, ORDERS_2}
    assert plan.kept_findings == 0
    assert {item.key: item.silver_action for item in plan.to_read}[ORDERS] == "flagged"


def test_bioguardia_sidecars_are_staged_with_their_silver_action() -> None:
    # ODP-149: BioGuardia has Silver, so its findings are staged like any other.
    actions = silver_actions()
    assert actions[("bioguardia_ops", "devices")] == "flagged"
    plan = plan_staging(_listed((BIOGUARDIA, "e1")), {}, actions, full=False)
    assert [(item.key, item.silver_action) for item in plan.to_read] == [
        (BIOGUARDIA, "flagged")
    ]
    with pytest.raises(QuarantineStageError, match="bioguardia_ops.devices"):
        plan_staging(_listed((BIOGUARDIA, "e1")), {}, ACTIONS, full=False)


def test_a_sidecar_without_policy_fails_even_when_the_rest_is_unchanged() -> None:
    unknown = ORDERS.replace("/orders/", "/refunds/")
    registered = {ORDERS: _staged(ORDERS, "e1", "excluded", 1)}
    with pytest.raises(QuarantineStageError, match="olist_synth_cdc.refunds"):
        plan_staging(
            _listed((ORDERS, "e1"), (unknown, "e2")), registered, ACTIONS, full=False
        )


def test_full_plan_reads_every_eligible_sidecar_and_keeps_nothing() -> None:
    registered = {ORDERS: _staged(ORDERS, "e1", "excluded", 1)}
    actions = {**ACTIONS, ("bioguardia_ops", "devices"): "flagged"}
    plan = plan_staging(
        _listed((ORDERS, "e1"), (BIOGUARDIA, "e2")), registered, actions, full=True
    )
    assert sorted(item.key for item in plan.to_read) == sorted([ORDERS, BIOGUARDIA])
    assert plan.kept_findings == 0
    assert plan.removed == ()


# --- prepare: reads, staging object, SQL ------------------------------------


def test_first_run_restages_everything_and_registers_get_etags() -> None:
    store = _store({ORDERS: _finding(0) + _finding(1), REVIEWS: _finding(4)})
    state = InMemoryQuarantineState()
    run = _prepare(_io(store, state))
    assert run.full_reason == "no staged sidecar registered"
    assert run.sql is not None
    assert "CREATE OR REPLACE TABLE gold_staging.`quarantine_findings`" in run.sql
    assert "MERGE" not in run.sql
    assert "assert_true(COUNT(*) = 3," in run.sql
    assert {item.key: item.finding_count for item in run.staged} == {
        ORDERS: 2,
        REVIEWS: 1,
    }
    assert {item.key: item.etag for item in run.staged} == {
        ORDERS: _etag(store, ORDERS),
        REVIEWS: _etag(store, REVIEWS),
    }
    body = store.objects[(WH, staging_key("r1"))]["Body"].decode()  # type: ignore[union-attr]
    assert f'"{LINE_COLUMN}":"0"' in body
    assert f'"{LINE_COLUMN}":"1"' in body


def test_unchanged_sidecars_are_not_read_and_nothing_is_written() -> None:
    store = _store({ORDERS: _finding(0), REVIEWS: _finding(4)})
    state = InMemoryQuarantineState(
        [
            _registered(store, ORDERS, 1, "excluded"),
            _registered(store, REVIEWS, 1, "flagged"),
        ]
    )
    run = _prepare(_io(store, state))
    assert run.sql is None
    assert _gets(store) == []
    assert run.staged == ()
    assert run.expected_rows == 2
    assert (WH, staging_key("r1")) not in store.objects


def test_a_new_sidecar_is_the_only_one_read_and_merged() -> None:
    store = _store({ORDERS: _finding(0), ORDERS_2: _finding(1) + _finding(2)})
    state = InMemoryQuarantineState([_registered(store, ORDERS, 1, "excluded")])
    run = _prepare(_io(store, state))
    assert _gets(store) == [ORDERS_2]
    assert run.full_reason is None
    assert run.sql is not None
    assert "MERGE INTO gold_staging.`quarantine_findings` AS t" in run.sql
    assert "CREATE OR REPLACE TABLE" not in run.sql
    assert f"AND t.`quarantine_object_key` IN ('{ORDERS_2}')" in run.sql
    assert "assert_true(COUNT(*) = 3," in run.sql


def test_a_shorter_replacement_deletes_its_missing_lines() -> None:
    store = _store({ORDERS: _finding(0)})
    state = InMemoryQuarantineState([_registered(store, ORDERS, 3, "excluded")])
    store.put_object(Bucket=RAW, Key=ORDERS, Body=_finding(5))  # new ETag
    run = _prepare(_io(store, state))
    assert run.plan.replaced == (ORDERS,)
    assert run.sql is not None
    assert "WHEN NOT MATCHED BY SOURCE" in run.sql
    assert f"IN ('{ORDERS}')" in run.sql
    assert "THEN DELETE;" in run.sql
    assert run.expected_rows == 1


def test_a_removed_sidecar_deletes_its_findings_from_an_empty_source() -> None:
    store = _store({ORDERS: _finding(0)})
    state = InMemoryQuarantineState(
        [
            _registered(store, ORDERS, 1, "excluded"),
            StagedSidecar(ORDERS_2, "old", "olist_synth_cdc", "orders", "excluded", 2),
        ]
    )
    run = _prepare(_io(store, state))
    assert run.plan.removed == (ORDERS_2,)
    assert run.sql is not None
    assert "WHERE 1 = 0" in run.sql
    assert "rows.jsonl" not in run.sql
    assert f"IN ('{ORDERS_2}')" in run.sql
    assert run.expected_rows == 1


@pytest.mark.parametrize(
    ("columns", "reason"),
    [
        (None, "gold_staging.quarantine_findings is missing"),
        (("source_id",), "gold_staging.quarantine_findings has no sidecar_line"),
    ],
)
def test_a_missing_table_or_column_takes_the_full_path(
    columns: tuple[str, ...] | None, reason: str
) -> None:
    store = _store({ORDERS: _finding(0)})
    state = InMemoryQuarantineState([_registered(store, ORDERS, 1, "excluded")])
    run = _prepare(_io(store, state, columns))
    assert run.full_reason == reason
    assert _gets(store) == [ORDERS]
    assert run.sql is not None
    assert "CREATE OR REPLACE TABLE" in run.sql
    assert "assert_true(COUNT(*) = 1," in run.sql


def test_full_rebuild_restages_registered_sidecars() -> None:
    store = _store({ORDERS: _finding(0)})
    state = InMemoryQuarantineState([_registered(store, ORDERS, 1, "excluded")])
    run = _prepare(_io(store, state), full_rebuild=True)
    assert run.full_reason == "--full-rebuild"
    assert _gets(store) == [ORDERS]
    assert run.sql is not None
    assert "CREATE OR REPLACE TABLE" in run.sql


def test_the_etag_of_the_bytes_read_is_registered() -> None:
    class Racing(FakeS3):
        def get_object(self, *, Bucket: str, Key: str) -> dict[str, object]:
            # The sidecar is rewritten between the listing and the read.
            self.objects[(Bucket, Key)]["Body"] = _finding(9)
            return super().get_object(Bucket=Bucket, Key=Key)

    store = Racing()
    store.put_object(Bucket=RAW, Key=ORDERS, Body=_finding(0))
    listed_etag = _etag(store, ORDERS)
    run = _prepare(_io(store, InMemoryQuarantineState()))
    assert run.staged[0].etag != listed_etag
    assert run.staged[0].etag == _etag(store, ORDERS)


def test_a_sidecar_line_that_is_not_json_names_the_key_and_line() -> None:
    store = _store({ORDERS: _finding(0) + b"{not json\n"})
    with pytest.raises(QuarantineStageError, match=r"orders\.json\.jsonl: line 1"):
        _prepare(_io(store, InMemoryQuarantineState()))


# --- SQL text: paths and counts only (AGENTS.md section 8) ------------------


def test_staged_sql_names_paths_only_and_values_stay_in_the_jsonl() -> None:
    store = _store({ORDERS: _finding(0)})
    state = InMemoryQuarantineState([_registered(store, ORDERS, 1, "excluded")])
    store.put_object(Bucket=RAW, Key=ORDERS_2, Body=_finding(1, customer=_SECRET))
    for full in (False, True):
        run = _prepare(_io(store, state), full_rebuild=full)
        assert run.sql is not None
        assert _SECRET not in run.sql
        assert _CITY not in run.sql
        assert "VALUES" not in run.sql
        assert (
            f"s3a://{WH}/gold/_staging/r1/gold_staging/quarantine_findings/rows.jsonl"
            in run.sql
        )
        written = store.objects[(WH, staging_key("r1"))]["Body"].decode()  # type: ignore[union-attr]
        assert _SECRET in written
        assert _CITY not in written  # the record itself is never staged


def test_merge_rejects_a_key_that_could_break_the_literal() -> None:
    bad = ORDERS.replace("orders.json", "o'x")
    with pytest.raises(QuarantineStageError, match="cannot be rendered"):
        render_merge_sql(
            warehouse_bucket=WH, row_count=1, replaced_keys=(bad,), expected_rows=1
        )


def test_merge_needs_the_keys_it_replaces() -> None:
    with pytest.raises(QuarantineStageError, match="needs the keys"):
        render_merge_sql(
            warehouse_bucket=WH, row_count=1, replaced_keys=(), expected_rows=1
        )


def test_empty_load_sql_does_not_read_a_staging_object() -> None:
    sql = render_load_sql(warehouse_bucket=WH, row_count=0)
    assert "WHERE 1 = 0" in sql
    assert "rows.jsonl" not in sql
    assert "CREATE NAMESPACE IF NOT EXISTS gold_staging" in sql
    assert "assert_true(COUNT(*) = 0," in sql


def test_load_sql_rejects_a_bucket_that_could_break_the_path() -> None:
    with pytest.raises(QuarantineStageError, match="simple S3 identifier"):
        render_load_sql(warehouse_bucket="odp/warehouse", row_count=0)


def test_encode_writes_the_sidecar_line() -> None:
    row = QuarantineFindingRow(
        source_id="s",
        dataset="d",
        source_dataset="s.d",
        reason="r",
        field=None,
        business_key="{}",
        record_index=1,
        quarantine_object_key="quarantine/s/d/x.jsonl",
        detail="r at record_index=1",
        sidecar_line=4,
    )
    body = encode_findings_jsonl((row,)).decode()
    assert '"field_name":null' in body
    assert f'"{LINE_COLUMN}":"4"' in body


# --- medallion_build: registry written after Spark, run state ----------------


class _Spark:
    def __init__(self, status: int = 0) -> None:
        self.status = status
        self.scripts: list[str] = []

    def __call__(self, command: Sequence[str], env: Mapping[str, str]) -> int:
        del command
        self.scripts.append(Path(env["ODP_SPARK_SQL"]).read_text(encoding="utf-8"))
        return self.status


@pytest.fixture
def gold_pending(monkeypatch: pytest.MonkeyPatch) -> InMemoryPromotionRegistry:
    monkeypatch.setattr(medallion_build, "ensure_catalog_database", lambda _env: None)
    registry = InMemoryPromotionRegistry()
    registry.complete(
        SILVER, ("olist_synth_cdc", "orders"), None, run_label="s", mark_next=GOLD
    )
    for dataset, check in registry.open_checks(SILVER).items():
        registry.record_check(
            SILVER, dataset, check.marked_at, passed=True, run_label="s"
        )
    return registry


def _stage(
    registry: InMemoryPromotionRegistry,
    work: Path,
    spark: _Spark,
    io: StageIO,
    *,
    full_rebuild: bool = False,
) -> bool:
    return medallion_build.run_step(
        "stage-quarantine",
        work,
        {},
        spark,
        full_rebuild=full_rebuild,
        registry=registry,
        quarantine_io=io,
    )


def test_a_run_with_nothing_new_runs_no_spark_and_keeps_gold_pending(
    gold_pending: InMemoryPromotionRegistry, tmp_path: Path
) -> None:
    store = _store({ORDERS: _finding(0)})
    state = InMemoryQuarantineState([_registered(store, ORDERS, 1, "excluded")])
    marks = refresh.gold_marks(gold_pending)
    spark = _Spark()
    stale = tmp_path / "run-2" / "quarantine-sql"
    stale.mkdir(parents=True)
    (stale / "quarantine_findings.sql").write_text("-- old", encoding="utf-8")
    assert _stage(gold_pending, tmp_path / "run-2", spark, _io(store, state))
    assert spark.scripts == []
    assert list(stale.glob("*.sql")) == []
    assert state.record_calls == 0
    assert state.rows[ORDERS][1] == "seed"
    assert _gets(store) == []
    # dbt-build gates on these marks: Gold still builds after the no-op stage.
    assert refresh.gold_marks(gold_pending) == marks


def test_the_registry_is_written_only_after_spark_succeeds(
    gold_pending: InMemoryPromotionRegistry, tmp_path: Path
) -> None:
    store = _store({ORDERS: _finding(0), ORDERS_2: _finding(1)})
    state = InMemoryQuarantineState([_registered(store, ORDERS, 1, "excluded")])
    with pytest.raises(MedallionBuildError, match="failed"):
        _stage(gold_pending, tmp_path / "run-1", _Spark(status=1), _io(store, state))
    assert state.record_calls == 0
    assert set(state.staged()) == {ORDERS}

    spark = _Spark()
    assert _stage(gold_pending, tmp_path / "run-2", spark, _io(store, state))
    assert len(spark.scripts) == 1
    assert "MERGE INTO" in spark.scripts[0]
    assert set(state.staged()) == {ORDERS, ORDERS_2}
    assert state.rows[ORDERS_2][1] == "run-2"
    assert state.rows[ORDERS][1] == "seed"


def test_a_crash_after_the_commit_restages_the_same_keys(
    gold_pending: InMemoryPromotionRegistry, tmp_path: Path
) -> None:
    class Crashing(InMemoryQuarantineState):
        def record(self, *args, **kwargs) -> None:  # noqa: ANN002, ANN003
            raise RuntimeError("registry unreachable")

    store = _store({ORDERS: _finding(0), ORDERS_2: _finding(1)})
    seed = [_registered(store, ORDERS, 1, "excluded")]
    first = _Spark()
    with pytest.raises(RuntimeError, match="registry unreachable"):
        _stage(gold_pending, tmp_path / "run-1", first, _io(store, Crashing(seed)))
    state = InMemoryQuarantineState(seed)
    second = _Spark()
    assert _stage(gold_pending, tmp_path / "run-2", second, _io(store, state))
    # Same keys, same rows: the MERGE matched on key and line gives the same
    # table, and the registry now holds the new sidecar.
    assert first.scripts[0].replace("run-1", "run-2") == second.scripts[0]
    assert set(state.staged()) == {ORDERS, ORDERS_2}


def test_full_rebuild_reaches_the_stage_and_replaces_the_registry(
    gold_pending: InMemoryPromotionRegistry, tmp_path: Path
) -> None:
    store = _store({ORDERS: _finding(0)})
    state = InMemoryQuarantineState(
        [
            _registered(store, ORDERS, 1, "excluded"),
            StagedSidecar(ORDERS_2, "old", "olist_synth_cdc", "orders", "excluded", 2),
        ]
    )
    spark = _Spark()
    assert _stage(
        gold_pending, tmp_path / "run-3", spark, _io(store, state), full_rebuild=True
    )
    assert "CREATE OR REPLACE TABLE" in spark.scripts[0]
    assert set(state.staged()) == {ORDERS}
    assert state.rows[ORDERS][1] == "run-3"


def test_a_policy_error_names_the_dataset_and_writes_nothing(
    gold_pending: InMemoryPromotionRegistry, tmp_path: Path
) -> None:
    unknown = ORDERS.replace("/orders/", "/refunds/")
    store = _store({ORDERS: _finding(0), unknown: _finding(1)})
    state = InMemoryQuarantineState()
    spark = _Spark()
    with pytest.raises(MedallionBuildError, match="olist_synth_cdc.refunds"):
        _stage(gold_pending, tmp_path / "run-1", spark, _io(store, state))
    assert spark.scripts == []
    assert state.record_calls == 0
    assert (WH, staging_key("run-1")) not in store.objects


def test_make_stage_quarantine_loads_through_spark() -> None:
    text = (ROOT / "Makefile").read_text(encoding="utf-8")
    block = text.split("stage-quarantine:", maxsplit=1)[1].split(
        "\ndbt-parse:",
        maxsplit=1,
    )[0]
    assert "$(call medallion_step,stage-quarantine)" in block
    # Spark loads the table; the Trino service is not started (the trino-auth
    # prerequisite only writes the secrets the spark service mounts, ODP-141).
    assert "--wait trino" not in block
    assert "exec -T trino" not in block
