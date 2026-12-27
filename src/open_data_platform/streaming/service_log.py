"""Entry point of the ``telemetry-bronze`` container: keeps its log (ODP-220).

What a reader can rely on: ``docs/architecture/service-log.md``.

Starts ``telemetry_bronze_service`` and passes its output on unchanged. Each
line also goes, masked and with a UTC time, to a file per hour on the checkpoint
volume. A thread uploads the files to MinIO, and a file is deleted only after
its last upload. What a start leaves, the next one uploads.

The log must never stop the stream. The threads that read the service's output
never wait for MinIO, a line that cannot be written is counted, and an error in
this module leaves the service running with ``docker logs`` only.

Only ``run`` is logged; the other modes replace this process.
"""

from __future__ import annotations

import fcntl
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import IO, Any

from open_data_platform.step_failure import Mask, describe
from open_data_platform.streaming.telemetry_bronze import CHECKPOINT_ROOT, SERVICE_START

SERVICE = "telemetry-bronze"
COMMAND = (
    sys.executable,
    "-m",
    "open_data_platform.streaming.telemetry_bronze_service",
)
BUCKET = "ODP_SERVICE_LOG_BUCKET"
KEEP_DAYS = 30
UPLOAD_SECONDS = 60.0
LINE_LIMIT = 64 * 1024
# The end of a cut line can hold the beginning of a secret, a CPF or an e-mail.
CUT_MARGIN = 256
# The log gives way to the checkpoints, which are on the same volume.
WAITING_LIMIT = 200 * 1024 * 1024
FREE_SPACE = 1024**3
# Docker sends SIGKILL 10 seconds after the SIGTERM of `docker stop`.
STOP_WAIT, END_WAIT = 5.0, 10.0
PIPE_WAIT = 2.0

START_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
# Lines that are written also when there is no room for others.
MUST = (b"event=step_failed ", b"service_log: ")
# Lines that are left out and counted, by what the count calls them.
INFO = rb"\d\d/\d\d/\d\d \d\d:\d\d:\d\d INFO "
LEFT_OUT = {
    # Kafka logs several of these per 500 rows: 95% of the log of a catch-up.
    "Kafka seek messages": re.compile(
        INFO + rb"(?:SubscriptionState|KafkaConsumer): "
        rb"\[Consumer [^\]]*\] (?:Seeking to |Resetting offset for partition )"
    ),
    # Spark logs several per task: 95% of a trigger's log (ODP-236). A task that
    # fails is also a WARN or an ERROR of these classes, which stays.
    "Spark task messages": re.compile(
        INFO + rb"(?:TaskSetManager|ShuffleBlockFetcherIterator|Executor"
        rb"|DataWritingSparkTask): "
    ),
}


def utc_now() -> datetime:
    return datetime.now(UTC)


def _stamp(moment: datetime) -> str:
    return f"{moment:%Y-%m-%dT%H:%M:%S}.{moment.microsecond // 1000:03d}Z"


STAMP_LENGTH = len("2026-12-27T12:00:00.000Z ")


def _own(now: str, text: str) -> bytes:
    return f"{now} service_log: {text}\n".encode()


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(fd, view) :]


def _say(text: str) -> None:
    """In ``docker logs``. On stdout: the failure line is the last on stderr."""
    with suppress(OSError):
        _write_all(1, f"service_log: {text}\n".encode())


# -- the folder of a start ----------------------------------------------------


@contextmanager
def _locked(path: Path) -> Iterator[None]:
    with path.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def _hold(folder: Path) -> IO[str] | None:
    """The lock of a start, or None while another process holds it."""
    handle = (folder / ".lock").open("a")
    try:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        return None
    return handle


def claim_start(
    root: Path, clock: Callable[[], datetime] = utc_now
) -> tuple[Path, IO[str] | None]:
    """A folder of this start's own, named after its second.

    When another start took this second, the next one is used.
    """
    root.mkdir(parents=True, exist_ok=True)
    while True:
        folder = root / clock().strftime(START_FORMAT)
        with _locked(root / ".lock"):  # so that nobody removes it before _hold
            with suppress(FileExistsError):
                folder.mkdir()
                return folder, _hold(folder)
        time.sleep(0.1)


# -- the files ----------------------------------------------------------------


class ServiceLog:
    """The files of one start: one per UTC hour, in ``folder``."""

    def __init__(
        self,
        folder: Path,
        mask: Mask,
        clock: Callable[[], datetime] = utc_now,
        limit: int = WAITING_LIMIT,
        free: int = FREE_SPACE,
    ) -> None:
        self.folder = folder
        self._mask = mask
        self._margin = max(CUT_MARGIN, mask.longest)
        self._clock = clock
        self._limit, self._free = limit, free
        self._lock = threading.RLock()
        self._hour = ""
        self._closed = False
        self._waiting, self._checked = 0, float("-inf")
        self._has_room = True
        # Lines that must not be lost and could not be written yet.
        self._owed: list[bytes] = []
        self._lost: list[Any] = [0, "", ""]  # count, first and last time
        self._left_out: dict[str, tuple[int, str]] = {}  # kind: count, first time

    def add(self, lines: Sequence[tuple[bytes, int]]) -> None:
        """Write ``lines``; each has the number of bytes cut from its end."""
        with self._lock:
            if self._closed:
                return
            now = _stamp(self._clock())
            room = self._room()
            kept = []
            for raw, cut in lines:
                kind = next((k for k, p in LEFT_OUT.items() if p.match(raw)), None)
                if kind:
                    count, since = self._left_out.get(kind, (0, now))
                    self._left_out[kind] = (count + 1, since)
                elif room or raw.startswith(MUST):
                    kept.append(self._line(now, raw, cut))
                else:
                    self._lose(1, now)
            self._write(kept, now, room)

    def note(self, text: str) -> None:
        """A line of this module: also in ``docker logs``, on stdout."""
        _say(text)
        with self._lock:
            if not self._closed:
                now = _stamp(self._clock())
                self._write([_own(now, text)], now)

    def close(self, text: str) -> None:
        """The counts and the end line. Nothing is written after them."""
        with self._lock:
            now = _stamp(self._clock())
            if not self._write([_own(now, text)], now, room=True, end=True):
                _say("the end of the log was not kept")
            self._closed = True

    def files(self) -> list[tuple[Path, int, bool]]:
        """Oldest first: path, size, and whether nothing more is added to it.

        A later hour than the last write's: its first write failed and comes again.
        """
        with self._lock:
            return [
                (path, path.stat().st_size, self._closed or path.stem < self._hour)
                for path in sorted(self.folder.glob("*.log"))
            ]

    def _line(self, now: str, raw: bytes, cut: int) -> bytes:
        text = self._mask(raw.decode("utf-8", "replace"))
        if cut:
            text = f"{text[: -self._margin]}[cut: {cut + self._margin} bytes]"
        return f"{now} {text}\n".encode()

    def _lose(self, count: int, now: str) -> None:
        if count and not self._lost[0]:
            _say("lines are not kept, no space")
        if count:
            self._lost = [self._lost[0] + count, self._lost[1] or now, now]

    def _write(
        self, lines: list[bytes], now: str, room: bool = False, end: bool = False
    ) -> bool:
        """What is owed, the counts that are due, then ``lines``: all or nothing."""
        # Never an earlier hour: its file may be uploaded and gone.
        hour = max(self._hour, f"{now[:13]}Z")
        counts = []
        left_out_due = end or (lines and hour != self._hour != "")
        lost_due = self._lost[0] and room
        if left_out_due:
            for kind, (count, since) in self._left_out.items():
                counts.append(_own(now, f"{count} {kind} left out since {since}"))
        if lost_due:
            text = "{} lines not kept from {} to {}".format(*self._lost)
            counts.append(_own(now, text))
        data = b"".join([*self._owed, *counts, *lines])
        if not data:
            return True
        try:
            self.folder.mkdir(parents=True, exist_ok=True)
            with (self.folder / f"{hour}.log").open("ab", buffering=0) as file:
                size = os.fstat(file.fileno()).st_size
                try:
                    _write_all(file.fileno(), data)
                except OSError:
                    file.truncate(size)
                    raise
        except OSError:
            must = [line for line in lines if line[STAMP_LENGTH:].startswith(MUST)]
            self._owed += must
            self._lose(len(lines) - len(must), now)
            return False
        self._hour, self._owed = hour, []
        self._waiting += len(data)
        if left_out_due:
            self._left_out = {}
        if lost_due:
            self._lost = [0, "", ""]
        return True

    def _room(self) -> bool:
        """Looks at the volume once a second at most."""
        if time.monotonic() - self._checked >= 1.0:
            self._checked = time.monotonic()
            self._waiting = 0
            for path in self.folder.parent.glob("*/*.log"):
                with suppress(OSError):  # uploaded and deleted meanwhile
                    self._waiting += path.stat().st_size
            with suppress(OSError):
                disk = os.statvfs(self.folder.parent)
                self._has_room = disk.f_bavail * disk.f_frsize >= self._free
        return self._has_room and self._waiting < self._limit


class Reader(threading.Thread):
    """Passes one stream of the service on, and gives its lines to the log."""

    def __init__(self, stream: IO[bytes], out: int, log: ServiceLog) -> None:
        super().__init__(daemon=True)
        self._stream, self._out, self._log = stream, out, log
        self._rest, self._cut = b"", 0

    def run(self) -> None:
        while chunk := os.read(self._stream.fileno(), 65536):
            with suppress(OSError):  # keep reading: a full pipe stops the service
                _write_all(self._out, chunk)
            self._give(chunk)
        if self._rest:
            self._give(b"\n")

    def _give(self, chunk: bytes) -> None:
        *ends, rest = chunk.split(b"\n")
        lines = []
        for part in ends:
            self._take(part)
            lines.append((self._rest, self._cut))
            self._rest, self._cut = b"", 0
        self._take(rest)
        try:
            if lines:
                self._log.add(lines)
        except Exception as exc:  # noqa: BLE001 - the service goes on
            with suppress(Exception):
                self._log.note(f"{len(lines)} lines not kept, {type(exc).__name__}")

    def _take(self, part: bytes) -> None:
        room = LINE_LIMIT - len(self._rest)
        self._rest += part[:room]
        self._cut += max(0, len(part) - room)


# -- the upload ---------------------------------------------------------------


def s3_client(env: Mapping[str, str]) -> Any:
    from botocore.config import Config

    from open_data_platform.object_storage import client_from_env

    config = Config(
        connect_timeout=3, read_timeout=10, retries={"total_max_attempts": 1}
    )
    return client_from_env(env, config)


def keep_days_rule(days: int = KEEP_DAYS) -> dict[str, Any]:
    rule = {
        "ID": f"delete-after-{days}-days",
        "Status": "Enabled",
        # Only the log, also when the setting names a bucket with other data.
        "Filter": {"Prefix": f"{SERVICE}/"},
        "Expiration": {"Days": days},
    }
    return {"Rules": [rule]}


class Uploader(threading.Thread):
    """Uploads this start's files and what earlier starts left."""

    def __init__(
        self,
        log: ServiceLog,
        env: Mapping[str, str],
        connect: Callable[[Mapping[str, str]], Any] = s3_client,
        interval: float = UPLOAD_SECONDS,
    ) -> None:
        super().__init__(daemon=True)
        self._log, self._env, self._connect = log, env, connect
        self._interval = interval
        self._closing = threading.Event()
        self._client: Any = None
        self._bucket = env.get(BUCKET) or "odp-service-logs"
        self._sent: dict[Path, int] = {}
        # What does not work now, so that it is said once.
        self._broken: set[str] = set()

    def finish(self, seconds: float) -> None:
        """A last round, for at most ``seconds``. The rest waits on the volume."""
        self._closing.set()
        self.join(seconds)

    def run(self) -> None:
        while True:
            last = self._closing.is_set()
            self._try("upload", self._round)
            if last:
                return
            self._closing.wait(self._interval)

    def _try(self, what: str, action: Callable[[], None]) -> None:
        try:
            action()
        except Exception as exc:  # noqa: BLE001 - tried again in the next round
            self._client = None  # and the bucket and its rule are looked at again
            if what not in self._broken:
                self._broken.add(what)
                failure = describe(exc, self._env)
                self._log.note(
                    f"{what} does not work: {failure.error_type}, {failure.message}"
                )
        else:
            if what in self._broken:
                self._broken.remove(what)
                self._log.note(f"{what} works again")

    def _round(self) -> None:
        client = self._client
        if client is None:
            from open_data_platform.object_storage import ensure_bucket

            client = self._connect(self._env)
            ensure_bucket(client, self._bucket)
            self._client = client
            # A rule that fails does not hold the upload back.
            self._try("the 30-day rule of the bucket", lambda: self._set_rule(client))
        for path, size, final in self._log.files():
            self._send(client, path, size, final)
        for folder in sorted(self._log.folder.parent.iterdir()):
            if folder.is_dir() and folder != self._log.folder:
                # One that fails does not hold the others back.
                send = partial(self._send_left, client, folder)
                self._try(f"upload of the start {folder.name}", send)

    def _set_rule(self, client: Any) -> None:
        client.put_bucket_lifecycle_configuration(
            Bucket=self._bucket, LifecycleConfiguration=keep_days_rule()
        )

    def _send_left(self, client: Any, folder: Path) -> None:
        """The files of an earlier start, unless it still runs."""
        with _locked(folder.parent / ".lock"):
            handle = _hold(folder)
        if handle is None:
            return
        with handle:
            for path in sorted(folder.glob("*.log")):
                if time.time() - path.stat().st_mtime > KEEP_DAYS * 86400:
                    path.unlink()
                    self._log.note(
                        f"{folder.name}/{path.name} waited more than {KEEP_DAYS} days:"
                        " deleted, not uploaded"
                    )
                else:
                    self._send(client, path, path.stat().st_size, final=True)
            # Not at once: the clock may be set back to this start's second.
            with suppress(ValueError):
                began = datetime.strptime(folder.name, START_FORMAT)
                if utc_now() - began.replace(tzinfo=UTC) > timedelta(hours=1):
                    shutil.rmtree(folder)

    def _send(self, client: Any, path: Path, size: int, final: bool) -> None:
        if size > self._sent.get(path, 0):
            with path.open("rb") as file:
                body = file.read(size)
            client.put_object(
                Bucket=self._bucket,
                Key=f"{SERVICE}/{path.parent.name}/{path.name}",
                Body=body,
                ContentType="text/plain; charset=utf-8",
            )
            self._sent[path] = size
        if final:
            path.unlink()
            self._sent.pop(path, None)


# -- the service --------------------------------------------------------------


def supervise(
    command: Sequence[str],
    env: Mapping[str, str],
    log: ServiceLog,
    uploader: Uploader,
) -> int:
    """Run ``command`` to its end and return its exit status, as a shell does."""
    stopped = threading.Event()
    child: subprocess.Popen[bytes] | None = None

    def kill() -> None:
        if child is not None:
            with suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGKILL)

    def stop(*_: object) -> None:
        # As before ODP-220, when the end of the container killed Spark.
        stopped.set()
        kill()

    def interrupt(*_: object) -> None:
        if child is not None:
            child.send_signal(signal.SIGINT)

    before = {
        number: signal.signal(number, handler)
        for number, handler in ((signal.SIGTERM, stop), (signal.SIGINT, interrupt))
    }
    try:
        child = subprocess.Popen(
            list(command),
            env={**env, SERVICE_START: log.folder.name},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
        if stopped.is_set():
            kill()
        assert child.stdout is not None and child.stderr is not None
        readers = [Reader(child.stdout, 1, log), Reader(child.stderr, 2, log)]
        for thread in (*readers, uploader):
            thread.start()
        status = child.wait()
        for _ in range(2):
            until = time.monotonic() + PIPE_WAIT
            for reader in readers:
                reader.join(max(0.0, until - time.monotonic()))
            kill()  # what the service left behind
        if any(reader.is_alive() for reader in readers):
            log.note("the output did not end with the service: its rest is not kept")
        if stopped.is_set():
            status = -signal.SIGTERM
        status = 128 - status if status < 0 else status
        log.close("stopped" if stopped.is_set() else f"ended with status {status}")
        uploader.finish(STOP_WAIT if stopped.is_set() else END_WAIT)
        return status
    finally:
        if child is not None and child.returncode is None:
            kill()
        for number, handler in before.items():
            signal.signal(number, handler)


def main(argv: Sequence[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    command = [*COMMAND, *args]
    if args[:1] != ["run"]:
        os.execv(command[0], command)
    root = CHECKPOINT_ROOT / "service-logs" / SERVICE
    try:
        folder, lock = claim_start(root)
    except OSError:  # no space: the log makes the folder when it can
        folder, lock = root / utc_now().strftime(START_FORMAT), None
    try:
        log = ServiceLog(folder, Mask(os.environ))
        return supervise(command, os.environ, log, Uploader(log, os.environ))
    finally:
        if lock is not None:
            lock.close()


if __name__ == "__main__":
    sys.exit(main())
