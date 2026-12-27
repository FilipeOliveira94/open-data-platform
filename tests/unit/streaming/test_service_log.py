"""The log of ``telemetry-bronze`` in MinIO (ODP-220).

A shell script stands in for the service and a dictionary for the bucket. The
planted values are made up. No Spark, no Compose.
"""

from __future__ import annotations

import json
import os
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import quote

import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from open_data_platform.step_failure import Mask
from open_data_platform.streaming import service_log as sl
from open_data_platform.streaming import telemetry_bronze_service as service

CPF, EMAIL, PASSWORD = "111.444.777-35", "ana.souza@example.com", 's3cr3t/Pa"55 word'
ENV = {"POSTGRES_PASSWORD": PASSWORD, sl.BUCKET: "logs"}
VALUES = f"{EMAIL} {CPF} {PASSWORD}"
FAILURE = "event=step_failed run_id=x step=telemetry-bronze error_type=spark_error"
NOON = datetime(2026, 12, 27, 12, 0, 5, 678_000, tzinfo=UTC)
STAMP = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z"
HOUR = "2026-12-27T12Z.log"
FIXTURES = Path(__file__).parents[2] / "fixtures"


class Bucket:
    """What the uploader uses of an S3 client. ``refuse`` can raise."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.sizes: dict[str, list[int]] = {}
        self.rules: list[dict] = []
        self.refuse = lambda action, key: None

    def head_bucket(self, Bucket: str) -> None:
        self.refuse("head", Bucket)

    def create_bucket(self, Bucket: str) -> None:
        self.refuse("create", Bucket)

    def put_bucket_lifecycle_configuration(self, Bucket, LifecycleConfiguration):
        self.refuse("rule", Bucket)
        self.rules.append(LifecycleConfiguration)

    def put_object(self, Bucket: str, Key: str, Body: bytes, ContentType: str) -> None:
        self.refuse("put", Key)
        assert Bucket == "logs"
        self.objects[Key] = Body
        self.sizes.setdefault(Key, []).append(len(Body))

    def text(self) -> str:
        return b"".join(self.objects[key] for key in sorted(self.objects)).decode()


def down(*_: object) -> None:
    raise EndpointConnectionError(endpoint_url=f"http://{EMAIL}")


def denied(only: str):
    def refuse(action: str, _key: str) -> None:
        if action == only:
            raise ClientError({"Error": {"Code": "AccessDenied"}}, action)

    return refuse


class Clock:
    def __init__(self, now: datetime = NOON) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture
def bucket() -> Bucket:
    return Bucket()


@pytest.fixture
def root(tmp_path: Path) -> Path:
    return tmp_path / "service-logs" / sl.SERVICE


def make_log(root: Path, clock=None, **limits) -> sl.ServiceLog:
    clock = clock or Clock()
    folder, _ = sl.claim_start(root, clock)
    return sl.ServiceLog(folder, Mask(ENV), clock, **{"free": 0, **limits})


def add(log: sl.ServiceLog, *lines: str) -> None:
    log.add([(line.encode(), 0) for line in lines])


def upload(log: sl.ServiceLog, bucket: Bucket) -> None:
    """One last round, in this thread."""
    uploader = sl.Uploader(log, ENV, lambda _env: bucket)
    uploader._closing.set()
    uploader.run()


def run(script: str, root: Path, bucket: Bucket, clock=sl.utc_now) -> tuple[int, Path]:
    folder, lock = sl.claim_start(root, clock)
    log = sl.ServiceLog(folder, Mask(ENV), free=0)
    uploader = sl.Uploader(log, ENV, lambda _env: bucket, interval=0.05)
    try:
        command = ["bash", "-c", script]
        return sl.supervise(command, {**os.environ, **ENV}, log, uploader), folder
    finally:
        lock.close()


# -- masking, before anything reaches the volume ------------------------------


@pytest.mark.parametrize("stream", ["", " >&2"])
def test_planted_values_are_in_docker_logs_and_nowhere_else(
    root, bucket, capfd, stream
) -> None:
    forms = [VALUES, json.dumps(VALUES), quote(PASSWORD), quote(PASSWORD, safe="")]
    script = "".join(f"printf '%s\\n' {shlex.quote(form)}{stream}\n" for form in forms)
    # A value split between two reads, and one in a last line without its end.
    script += f"printf %s {shlex.quote(PASSWORD[:6])}{stream}; sleep 0.2\n"
    script += f"printf '%s\\n' {shlex.quote(PASSWORD[6:])}{stream}\n"
    script += f"printf %s {shlex.quote(VALUES)}{stream}"
    bucket.refuse = down  # so that the file stays
    _, folder = run(script, root, bucket)
    raw = "".join(capfd.readouterr())
    assert all(raw.count(value) >= 2 for value in (CPF, EMAIL, PASSWORD))
    assert json.dumps(PASSWORD)[1:-1] in raw and quote(PASSWORD) in raw

    kept = "".join(path.read_text() for path in folder.glob("*.log"))
    assert kept.count("[POSTGRES_PASSWORD]") == 6
    assert kept.count("[cpf]") == kept.count("[email]") == 3
    for value in (CPF, EMAIL, PASSWORD, PASSWORD[:6], PASSWORD[6:], "s3cr3t", "ana."):
        assert value not in kept


@pytest.mark.parametrize(
    ("text", "masked"),
    [
        ("url?user=x&password=odp&b=1", "url?user=x&password=[secret]&b=1"),
        ('{"secret_key": "abc", "n": 1}', '{"secret_key": "[secret]", "n": 1}'),
        (r"{\"password\":\"abc\"}", r"{\"password\":\"[secret]\"}"),
        ("fs.s3a.access.key=abc", "fs.s3a.access.key=[secret]"),
        ("\tssl.key.password = null", "\tssl.key.password = null"),
        ("password authentication failed", "password authentication failed"),
        ("a@b@c.example.com;x", "a@[email];x"),
        ("a@x.com/b@y.com|c@z.org d", "[email] d"),
        (r"a@x.com\nb@y.com", "[email]"),
    ],
)
def test_a_value_after_the_name_of_a_secret(text: str, masked: str) -> None:
    assert Mask({})(text) == masked


def test_a_secret_that_begins_with_another_is_masked_whole() -> None:
    mask = Mask({"A_PASSWORD": "abcdefgh", "B_PASSWORD": "abcdefgh-ijkl"})
    assert mask("x abcdefgh-ijkl abcdefgh") == "x [B_PASSWORD] [A_PASSWORD]"


@pytest.mark.parametrize(
    "word", ["a", "secret", "1", "a.", "password=", "a@a.", "a@b.co"]
)
def test_a_long_word_does_not_hold_the_reader(word: str) -> None:
    began = time.monotonic()
    Mask(ENV)((word * sl.LINE_LIMIT)[: sl.LINE_LIMIT])
    assert time.monotonic() - began < 1.0


# From 741 on, the line is not longer than the limit.
@pytest.mark.parametrize("before", range(1, 741, 23))
def test_a_cut_line_holds_no_part_of_a_value(root, monkeypatch, before) -> None:
    secret = "é%/" * 60  # 180 characters, 720 when URL-encoded
    monkeypatch.setattr(sl, "LINE_LIMIT", 4000)
    folder, _ = sl.claim_start(root)
    log = sl.ServiceLog(folder, Mask({"X_TOKEN": secret}), free=0)
    reader = sl.Reader(None, 1, log)
    head = "x" * (4000 - before)
    reader._give(f"{head}{quote(secret, safe='')}{EMAIL}\nnext\n".encode())
    cut, after = next(folder.glob("*.log")).read_text().splitlines()
    text = re.fullmatch(rf"{STAMP} (x+)(\[X_TOKEN\])?\[cut: (\d+) bytes\]", cut)
    assert text and int(text[3]) >= 720
    assert after.endswith("Z next")


# -- keys and times -----------------------------------------------------------


def test_a_failed_service_leaves_its_line_under_its_run_id(
    root, bucket, tmp_path, monkeypatch
) -> None:
    """The real supervisor, with a stand-in for the Spark job."""
    (tmp_path / "run_spark_kafka.sh").write_text("echo started; exit 3", "utf-8")
    monkeypatch.setenv("ODP_SPARK_DIR", str(tmp_path))
    status, folder = run(
        f"exec {sys.executable} -m {service.__name__} run", root, bucket, Clock()
    )
    assert folder.name == "2026-12-27T12:00:05Z"  # not the time it runs at
    assert status == 3
    [(key, body)] = bucket.objects.items()
    start = re.fullmatch(
        r"telemetry-bronze/(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)/\d{4}-\d\d-\d\dT\d\dZ\.log",
        key,
    )
    assert start and start[1] == folder.name
    lines = body.decode().splitlines()
    assert all(re.match(rf"{STAMP} ", line) for line in lines)
    [failure] = [line for line in lines if " event=step_failed " in line]
    assert f'run_id="{folder.name}"' in failure
    assert lines[-1].endswith("Z service_log: ended with status 3")
    assert not list(folder.glob("*.log"))  # uploaded, so not kept


def test_a_file_per_hour_and_no_way_back(root, bucket) -> None:
    clock = Clock()
    log = make_log(root, clock)
    add(log, "one")
    clock.now = NOON + timedelta(hours=1)
    add(log, "two")
    first, second = log.files()
    assert (first[0].name, first[2]) == (HOUR, True)
    assert (second[0].name, second[2]) == ("2026-12-27T13Z.log", False)
    upload(log, bucket)
    clock.now = NOON + timedelta(minutes=5)  # the clock is set back
    add(log, "three")
    upload(log, bucket)
    assert bucket.objects[f"telemetry-bronze/{log.folder.name}/{HOUR}"] == (
        b"2026-12-27T12:00:05.678Z one\n"
    )
    assert "12:05:05.678Z three" in bucket.text()
    assert all(sizes == sorted(sizes) for sizes in bucket.sizes.values())


def test_two_starts_in_one_second_have_two_folders(root) -> None:
    clock = Clock()
    first, _ = sl.claim_start(root, clock)
    timer = threading.Timer(0.3, lambda: setattr(clock, "now", NOON.replace(second=6)))
    timer.start()
    second, _ = sl.claim_start(root, clock)
    assert (first.name, second.name) == ("2026-12-27T12:00:05Z", "2026-12-27T12:00:06Z")


# -- the upload ---------------------------------------------------------------


def test_the_log_waits_on_the_volume_while_minio_is_down(root, bucket, capfd) -> None:
    bucket.refuse = down
    # Long enough for several tries.
    script = f"sleep 0.5; echo {shlex.quote(FAILURE)} >&2; exit 1"
    status, folder = run(script, root, bucket)
    assert status == 1 and not bucket.objects
    [left] = folder.glob("*.log")
    text = left.read_text()
    assert f" {FAILURE}\n" in text and text.endswith("ended with status 1\n")
    assert text.count("upload does not work: s3_unavailable") == 1  # not per try
    assert EMAIL not in text + "".join(capfd.readouterr())

    bucket.refuse = lambda *_: None
    run("exit 0", root, bucket)
    assert bucket.objects[f"telemetry-bronze/{folder.name}/{left.name}"] == (
        text.encode()
    )
    assert not left.exists()
    assert folder.exists()  # its name stays taken for an hour


def test_the_files_of_a_running_start_are_left_alone(root, bucket) -> None:
    folder, lock = sl.claim_start(root)
    (folder / HOUR).write_text("running\n")
    run("exit 0", root, bucket)
    assert (folder / HOUR).exists() and "running" not in bucket.text()
    lock.close()
    run("exit 0", root, bucket)
    assert not (folder / HOUR).exists() and "running" in bucket.text()


def test_an_old_file_is_deleted_and_a_younger_one_uploaded(root, bucket) -> None:
    for days in (31, 29):
        folder = root / f"2026-01-{days:02d}T00:00:00Z"
        folder.mkdir(parents=True)
        (folder / HOUR).write_text(f"waited {days} days\n")
        then = time.time() - days * 86400
        os.utime(folder / HOUR, (then, then))
    log = make_log(root)
    upload(log, bucket)
    upload(log, bucket)
    assert "waited 29 days" in bucket.text() and "waited 31 days" not in bucket.text()
    assert "2026-01-31T00:00:00Z/2026-12-27T12Z.log waited more" in bucket.text()
    assert [path for path in root.iterdir() if path.is_dir()] == [log.folder]


def test_a_later_hour_waits_for_an_earlier_one(root, bucket) -> None:
    clock = Clock()
    log = make_log(root, clock)
    add(log, "one")
    clock.now = NOON + timedelta(hours=1)
    log.close("ended with status 1")

    def refuse(action: str, key: str) -> None:
        if key.endswith(HOUR):
            down()

    bucket.refuse = refuse
    upload(log, bucket)
    assert not bucket.objects  # nor the end line: the start would look complete
    bucket.refuse = lambda *_: None
    upload(log, bucket)
    assert [key[-8:] for key in bucket.objects] == ["T12Z.log", "T13Z.log"]


def test_a_file_whose_first_write_failed_is_not_final(
    root, bucket, monkeypatch
) -> None:
    clock = Clock()
    log = make_log(root, clock)
    add(log, "one")
    clock.now = NOON + timedelta(hours=1)
    with monkeypatch.context() as broken:
        broken.setattr(sl, "_write_all", lambda *_: os.write(-1, b""))
        add(log, "lost")
    assert (log.folder / "2026-12-27T13Z.log").stat().st_size == 0

    def write_meanwhile(action: str, key: str) -> None:
        if action == "put" and key.endswith(HOUR):
            add(log, FAILURE)

    bucket.refuse = write_meanwhile
    sl.Uploader(log, ENV, lambda _env: bucket)._round()
    log.close("ended with status 1")
    upload(log, bucket)
    assert FAILURE in bucket.text() and "1 lines not kept" in bucket.text()


def test_a_start_that_cannot_be_uploaded_holds_back_no_other(root, bucket) -> None:
    for day in (1, 2):
        folder = root / f"2026-12-{day:02d}T00:00:00Z"
        folder.mkdir(parents=True)
        (folder / HOUR).write_text(f"day {day}\n")

    def refuse(_action: str, key: str) -> None:
        if "2026-12-01" in key:
            down()

    bucket.refuse = refuse
    log = make_log(root)
    upload(log, bucket)
    upload(log, bucket)
    assert "day 2" in bucket.text() and "day 1" not in bucket.text()
    assert (root / "2026-12-01T00:00:00Z" / HOUR).exists()
    assert "upload of the start 2026-12-01T00:00:00Z does not work" in bucket.text()


def test_an_output_that_stays_open_is_said(root, bucket, monkeypatch) -> None:
    monkeypatch.setattr(sl, "PIPE_WAIT", 1.0)
    began = time.monotonic()
    status, _ = run("setsid sleep 8 & echo x", root, bucket)
    # Both streams share one wait: `docker stop` leaves 10 seconds in all.
    assert time.monotonic() - began < 3.5
    assert status == 0 and "its rest is not kept" in bucket.text()


def test_an_upload_that_hangs_holds_neither_the_service_nor_its_end(
    root, bucket, monkeypatch, capfd
) -> None:
    hung = threading.Event()
    release = threading.Event()

    def hang(*_: object) -> None:
        hung.set()
        release.wait(20)

    bucket.refuse = hang
    monkeypatch.setattr(sl, "END_WAIT", 0.5)
    began = time.monotonic()
    # More than a pipe holds: the service would block if nobody read it.
    status, folder = run("seq 200000; exit 1", root, bucket)
    assert hung.is_set() and status == 1 and time.monotonic() - began < 8
    assert capfd.readouterr().out.count("\n") == 200_000
    assert sum(1 for _ in next(folder.glob("*.log")).open()) == 200_001
    release.set()


def test_the_rule_deletes_after_30_days_and_does_not_hold_the_upload(
    root, bucket
) -> None:
    log = make_log(root)
    add(log, "one")
    bucket.refuse = denied("rule")
    uploader = sl.Uploader(log, ENV, lambda _env: bucket)
    uploader._try("upload", uploader._round)
    assert "one" in bucket.text() and not bucket.rules
    bucket.refuse = lambda *_: None
    uploader._try("upload", uploader._round)
    uploader._try("upload", uploader._round)
    [rule] = bucket.rules[0]["Rules"]
    assert len(bucket.rules) == 1
    assert (rule["Status"], rule["Filter"]) == ("Enabled", {"Prefix": f"{sl.SERVICE}/"})
    assert rule["Expiration"] == {"Days": 30}
    notes = re.findall(r"service_log: the 30-day rule .*", bucket.text())
    assert "s3_access_denied" in notes[0] and "works again" in notes[1]


# -- no space -----------------------------------------------------------------


@pytest.mark.parametrize("limits", [{"limit": 10}, {"free": 1 << 60}])
def test_without_room_lines_are_counted_and_the_failure_line_is_kept(
    root, bucket, limits, capfd
) -> None:
    log = make_log(root, **limits)
    add(log, "first " * 20)
    log._checked = float("-inf")
    add(log, "a", "b", FAILURE, "c")
    log.close("ended with status 1")
    upload(log, bucket)
    text = [line.split(" ", 1)[1] for line in bucket.text().splitlines()]
    lost = 3 if "limit" in limits else 4  # below the limit the first line fits
    assert text[-3:] == [
        FAILURE,
        f"service_log: {lost} lines not kept from 2026-12-27T12:00:05.678Z "
        "to 2026-12-27T12:00:05.678Z",
        "service_log: ended with status 1",
    ]
    assert len(text) == 3 + ("limit" in limits)
    assert "lines are not kept" in capfd.readouterr().out


def test_lines_are_kept_again_when_there_is_room(root) -> None:
    log = make_log(root, free=1 << 60)
    add(log, "a", "b")
    log._free, log._checked = 0, float("-inf")
    add(log, "c")
    add(log, "d")
    lines = (log.folder / HOUR).read_text().splitlines()
    assert [line[25:47] for line in lines] == ["service_log: 2 lines n", "c", "d"]


def test_a_write_that_fails_halfway_leaves_no_half_line(root, monkeypatch) -> None:
    log = make_log(root)
    add(log, "whole")
    real = os.write
    full = [True]

    def write(fd: int, data) -> int:
        if fd > 2 and full[0]:
            if len(data) > 5:
                return real(fd, bytes(data)[:5])
            raise OSError(28, "No space left on device")
        return real(fd, data)

    monkeypatch.setattr(os, "write", write)
    add(log, "lost", FAILURE, "lost too")
    assert (log.folder / HOUR).read_text().endswith("Z whole\n")
    full[0] = False
    log.close("ended with status 1")
    text = (log.folder / HOUR).read_text()
    assert [line[25:45] for line in text.splitlines()] == [
        "whole",
        FAILURE[:20],
        "service_log: 2 lines",
        "service_log: ended w",
    ]


def test_a_folder_that_cannot_be_made_does_not_stop_the_service(
    tmp_path, bucket, capfd
) -> None:
    (tmp_path / "file").write_text("")
    log = sl.ServiceLog(tmp_path / "file" / "start", Mask(ENV))
    uploader = sl.Uploader(log, ENV, lambda _env: bucket)
    command = ["bash", "-c", "echo out; exit 1"]
    assert sl.supervise(command, os.environ, log, uploader) == 1
    out = capfd.readouterr().out
    assert "out\n" in out and "the end of the log was not kept" in out


# -- the messages that are left out -------------------------------------------

CONSUMER = "[Consumer clientId=consumer-1, groupId=spark-kafka-source-1] "
SEEKS = [
    f"26/12/24 10:00:00 INFO SubscriptionState: {CONSUMER}Seeking to latest offset of"
    " partition bioguardia.telemetry.readings.v1-0",
    f"26/12/24 10:00:00 INFO SubscriptionState: {CONSUMER}Resetting offset for"
    " partition bioguardia.telemetry.readings.v1-0 to position FetchPosition{offset=1}",
    f"26/12/24 10:00:00 INFO KafkaConsumer: {CONSUMER}Seeking to offset 5 for"
    " partition bioguardia.telemetry.readings.v1-0",
]
KEPT = [
    SEEKS[0].replace("INFO", "WARN"),
    SEEKS[2].replace("INFO", "ERROR"),
    f"26/12/24 10:00:00 INFO KafkaConsumer: {CONSUMER}Assigned to partition(s): x-0",
    "26/12/24 10:00:00 INFO Fetcher: Seeking to offset 5",
]


def test_only_kafkas_seek_messages_are_left_out_and_counted(root) -> None:
    clock = Clock()
    log = make_log(root, clock)
    add(log, *SEEKS, *KEPT)
    clock.now = NOON + timedelta(hours=1)
    add(log, "next hour")
    add(log, SEEKS[0])
    log.close("stopped")
    first, second = (path.read_text().splitlines() for path, *_ in log.files())
    assert [line[25:] for line in first] == KEPT
    assert [line[25:] for line in second] == [
        "service_log: 3 Kafka seek messages left out since 2026-12-27T12:00:05.678Z",
        "next hour",
        "service_log: 1 Kafka seek messages left out since 2026-12-27T13:00:05.678Z",
        "service_log: stopped",
    ]


def test_a_failed_task_is_kept_and_the_info_lines_about_tasks_are_not(root) -> None:
    """Printed by Spark 3.5.8: a failed write to Iceberg and a lost shuffle file.

    Stack traces and the path of the shuffle file are shortened.
    """
    lines = (FIXTURES / "service_log" / "failed_tasks.txt").read_text().splitlines()
    lines += [lines[0], *lines[6:9]]  # a trace right after a line that is left out
    clock = Clock()
    log = make_log(root, clock)
    add(log, *lines, SEEKS[0])
    clock.now += timedelta(minutes=1)
    add(log, lines[0])  # counted since the first one
    log.close("stopped")
    [(path, *_)] = log.files()
    kept = [line[25:] for line in path.read_text().splitlines()]
    classes = "TaskSetManager|ShuffleBlockFetcherIterator|Executor|DataWritingSparkTask"
    left_out = [line for line in lines if re.search(f" INFO ({classes}): ", line)]
    assert set(re.findall(f" INFO ({classes}): ", "\n".join(left_out))) == {
        *classes.split("|")
    }
    # The warnings, the errors, their traces and the other INFO lines, in order.
    assert kept == [line for line in lines if line not in left_out] + [
        f"service_log: {len(left_out) + 1} Spark task messages left out since"
        " 2026-12-27T12:00:05.678Z",
        "service_log: 1 Kafka seek messages left out since 2026-12-27T12:00:05.678Z",
        "service_log: stopped",
    ]
    text = "\n".join(kept)
    for name in classes.split("|"):
        assert f" ERROR {name}: " in text
    assert " WARN TaskSetManager: Lost task 1.0 in stage 0.0 (TID 1)" in text
    # Spark's INFO line on a repeated failure goes; its error and trace stay.
    assert any("Lost task 3.0" in line and "[duplicate 2]" in line for line in left_out)
    assert (
        "ERROR Executor: Exception in task 3.0 in stage 0.0 (TID 3)\n"
        "java.lang.RuntimeException: planted failure\n\tat org.apache.spark"
    ) in text


# -- the service itself -------------------------------------------------------


@pytest.mark.parametrize(
    ("script", "status"), [("exit 0", 0), ("exit 1", 1), ("kill -9 $$", 137)]
)
def test_exit_status_and_output_pass_through(root, bucket, capfdbinary, script, status):
    output = b"a\nb\xff\xe9\r\n\nno end"
    (root.parent.parent / "out").write_bytes(output)
    file = shlex.quote(str(root.parent.parent / "out"))
    got, _ = run(f"cat {file}; cat {file} >&2; {script}", root, bucket)
    assert got == status
    assert capfdbinary.readouterr() == (output, output)
    assert bucket.text().endswith(f"service_log: ended with status {status}\n")


def test_docker_stop_ends_at_once_with_what_the_service_started(
    tmp_path, bucket
) -> None:
    """The entry point as a process: SIGTERM, status 143, one end line."""
    (tmp_path / "run_spark_kafka.sh").write_text(
        f"echo $$ > {tmp_path}/pid; echo started; sleep 60 & wait", "utf-8"
    )
    env = {
        **os.environ,
        "ODP_SPARK_DIR": str(tmp_path),
        "ODP_STREAM_CHECKPOINT_ROOT": str(tmp_path),
        "MINIO_ENDPOINT_URL": "http://127.0.0.1:9",
        "MINIO_ROOT_USER": "someone",
        "MINIO_ROOT_PASSWORD": "something",
    }
    process = subprocess.Popen(
        [sys.executable, "-m", sl.__name__, "run"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert process.stdout is not None
    assert process.stdout.readline()  # the job runs, or the first notice
    deadline = time.monotonic() + 10
    while not (tmp_path / "pid").exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    job = int((tmp_path / "pid").read_text())
    began = time.monotonic()
    process.send_signal(signal.SIGTERM)
    _, err = process.communicate(timeout=20)
    assert process.returncode == 143 and time.monotonic() - began < 9
    assert b"step_failed" not in err
    with pytest.raises(ProcessLookupError):
        os.kill(job, 0)
    [file] = (tmp_path / "service-logs" / sl.SERVICE).glob("*/*.log")
    assert file.read_text().endswith("Z service_log: stopped\n")


def test_other_modes_run_without_a_log(tmp_path, monkeypatch) -> None:
    called: list[list[str]] = []

    def execv(_path: str, command: list[str]) -> None:
        called.append(command)
        raise SystemExit

    monkeypatch.setattr(os, "execv", execv)
    monkeypatch.setattr(sl, "CHECKPOINT_ROOT", tmp_path)
    for args in (["status"], ["drain", "--allow-data-loss"], []):
        with pytest.raises(SystemExit):
            sl.main(args)
        assert called.pop() == [*sl.COMMAND, *args]
    assert not list(tmp_path.iterdir())
