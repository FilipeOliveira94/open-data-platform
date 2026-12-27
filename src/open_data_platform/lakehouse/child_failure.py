"""Why a Spark or dbt child process failed (ODP-54, ODP-219).

``medallion_build`` used to see only an exit status. Spark's cause is read
from its error stream while that is copied through unchanged; dbt's from
``run_results.json`` and the JSON log it writes.

Both texts can quote row values, so nothing in them is repeated: they are
searched for words on the fixed lists below, and only the listed word is used.
Node names come from the structured fields of the dbt artifacts, or must be a
model file of this repository.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
import time
import traceback
from collections.abc import Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import IO, Any

from open_data_platform.step_failure import describe

# -- Spark ------------------------------------------------------------------

# Checks of the platform's own SQL and of the SCD2 job. Their text reaches us
# through Spark, so it is recognised and not repeated. It counts only on a line
# that raises it: Spark can also quote the statement that holds it.
_RAISED = re.compile(r"java\.lang\.RuntimeException: |^silver-scd2 failed: ")
_CHECK_WORDS: tuple[tuple[str, str, str], ...] = (
    (
        "volume guard: ",
        "volume_drop",
        "the volume guard found fewer rows than min_row_ratio allows",
    ),
    (
        "no complete execution in Bronze",
        "input_rejected",
        "Bronze has no complete execution",
    ),
    (
        ": a JSONL record is not an object of contract keys",
        "input_rejected",
        "a JSONL record is not an object of contract keys",
    ),
    (
        ": Bronze rows differ from the manifest count",
        "check_failed",
        "Bronze rows differ from the manifest count",
    ),
    (
        "snapshot check: ",
        "check_failed",
        "Silver does not hold one row per key of the execution",
    ),
    (
        " row count differs from the staging registry",
        "check_failed",
        "the quarantine table's row count differs from the staging registry",
    ),
    (
        ": Bronze has no row for ",
        "volume_drop",
        "an execution has no Bronze row; --allow-volume-drop applies it as empty",
    ),
    (
        ": executions in force without a Bronze object: ",
        "input_rejected",
        "an execution in force has no Bronze object",
    ),
)
# Words in Spark's error stream, most specific cause first: the first entry
# found anywhere in the stream wins. (word, error type, what the message says)
_SPARK_WORDS: tuple[tuple[str, str, str], ...] = (
    (
        "java.lang.OutOfMemoryError",
        "spark_out_of_memory",
        "Spark java.lang.OutOfMemoryError",
    ),
    ("No space left on device", "spark_disk_full", "Spark found no space on the disk"),
    *_CHECK_WORDS,
    *(
        (word, "spark_storage", f"Spark could not use S3, {word}")
        for word in (
            "InvalidAccessKeyId",
            "SignatureDoesNotMatch",
            "NoSuchBucket",
            "AccessDeniedException: s3a",
            "AWSBadRequestException",
            "AmazonS3Exception",
            "AWSClientIOException",
            "AWSS3IOException",
            "SdkClientException",
        )
    ),
    # Hadoop's reader of compressed files. Below S3: a read that S3 broke off
    # can end the same way.
    (
        "java.io.EOFException: Unexpected end of input stream",
        "input_rejected",
        "a compressed input file is cut short",
    ),
    # PostgreSQL refused the login. A login refused to psycopg has the same type.
    *(
        (f"PSQLException: {text}", "postgres_login", "PostgreSQL refused the login")
        for text in (
            "FATAL: password authentication failed",
            "FATAL: no pg_hba.conf entry",
            "The server requested SCRAM-based authentication, but no password",
        )
    ),
    ("is not permitted to log in", "postgres_login", "PostgreSQL refused the login"),
    *(
        (word, "spark_catalog", f"Spark could not use the Iceberg catalog, {word}")
        for word in ("PSQLException", "UncheckedSQLException")
    ),
    *(
        (word, "kafka_data_loss", "Kafka deleted messages before they were read")
        for word in ("KAFKA_DATA_LOSS", "OffsetOutOfRangeException")
    ),
    *(
        (word, "kafka_unavailable", f"Kafka does not answer, {word}")
        for word in (
            "org.apache.kafka.common.errors.TimeoutException",
            "org.apache.kafka.common.errors.DisconnectException",
            "No resolvable bootstrap urls",
        )
    ),
    *(
        (word, "kafka_error", f"Spark could not use Kafka, {word}")
        for word in (
            "UnknownTopicOrPartitionException",
            "TopicAuthorizationException",
            "org.apache.kafka.common.KafkaException",
        )
    ),
    ("CommitFailedException", "spark_error", "Spark CommitFailedException"),
    *(
        (word, "spark_missing_object", f"Spark {word}")
        for word in (
            "NoSuchTableException",
            "FileNotFoundException",
            "org.apache.iceberg.exceptions.NotFoundException",
        )
    ),
)
_SPARK_CONDITIONS = {
    **dict.fromkeys(
        (
            "TABLE_OR_VIEW_NOT_FOUND",
            "SCHEMA_NOT_FOUND",
            "PATH_NOT_FOUND",
            "COLUMN_NOT_FOUND",
            "FIELD_NOT_FOUND",
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
            "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION",
        ),
        "spark_missing_object",
    ),
    **dict.fromkeys(
        (
            "ARITHMETIC_OVERFLOW",
            "CANNOT_PARSE_TIMESTAMP",
            "CAST_INVALID_INPUT",
            "CAST_OVERFLOW",
            "DIVIDE_BY_ZERO",
            "INVALID_ARRAY_INDEX",
            "INVALID_FRACTION_OF_SECOND",
            "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION",
            "MERGE_CARDINALITY_VIOLATION",
            "NOT_NULL_ASSERT_VIOLATION",
            "NUMERIC_VALUE_OUT_OF_RANGE",
        ),
        "spark_bad_value",
    ),
    **dict.fromkeys(
        (
            "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
            "PARSE_SYNTAX_ERROR",
            "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        ),
        "spark_error",
    ),
}
# A condition opens a message: at the start of a line or after a class name.
_CONDITION = re.compile(r"(?:^|Exception: )\[([A-Z][A-Z0-9_.]*)\]")
# ``: "${NAME:?NAME is required}"`` in docker/spark/*.sh.
_UNSET = re.compile(
    r"^\S+: line \d+: ((?:ODP|POSTGRES|MINIO|ICEBERG)_[A-Z0-9_]+): \1 is required$"
)
_NOISE = re.compile(r"^\s+at |^\S+ \S+ (?:WARN|INFO|DEBUG) ")
# Spark's SparkExitCode.OOM.
_EXIT_OOM = 52
_LINE_LIMIT = 8192


class SparkScan:
    """Looks for a known word in each line of Spark's error stream.

    ``memory`` is for a process that runs for days: a word last seen more than
    that many seconds ago belongs to an error the process survived.
    """

    def __init__(self, memory: float | None = None) -> None:
        self._memory = memory
        # By rank: when it was last seen, the error type and the detail.
        self._found: dict[int, tuple[float, str, str]] = {}

    def feed(self, line: str) -> None:
        if _NOISE.match(line):
            return
        unset = _UNSET.match(line)
        if unset:
            self._keep(
                -1, "configuration", f"environment variable {unset[1]} is not set"
            )
        for rank, entry in enumerate(_SPARK_WORDS):
            if entry[0] in line and (entry not in _CHECK_WORDS or _RAISED.search(line)):
                self._keep(rank, *entry[1:])
                return
        condition = _CONDITION.search(line)
        if condition and condition[1] in _SPARK_CONDITIONS:
            name = condition[1]
            self._keep(len(_SPARK_WORDS), _SPARK_CONDITIONS[name], f"Spark {name}")

    def _keep(self, rank: int, error_type: str, detail: str) -> None:
        # Without a memory the first condition counts, else the newest.
        if self._memory is not None or rank not in self._found:
            self._found[rank] = (time.monotonic(), error_type, detail)

    def cause(self, status: int) -> tuple[str, str]:
        """Error type and detail for an exit ``status`` other than 0."""
        now = time.monotonic()
        for _, (seen, error_type, detail) in sorted(self._found.items()):
            if self._memory is None or now - seen <= self._memory:
                return error_type, detail
        if status == _EXIT_OOM:
            return "spark_out_of_memory", "Spark ended with its out-of-memory status"
        return "spark_error", _killed(status)


def _killed(status: int) -> str:
    """``subprocess`` gives a negative status, a shell 128 plus the signal."""
    number = -status if status < 0 else status - 128
    return f"killed by signal {number}" if 0 < number < 65 else ""


class ExitStatus(int):
    """An exit status that also carries what the error stream said."""

    scan: SparkScan | None = None


def spark_cause(status: int) -> tuple[str, str]:
    scan = getattr(status, "scan", None) or SparkScan()
    return scan.cause(int(status))


# -- what a Spark job written in Python says of its own failure -------------

# Types that say no cause: a listed word says more.
_VAGUE = {"", "spark_error", "unexpected"}


def leave_cause(path: Path, exc: BaseException) -> None:
    """In the job: its parent writes the line, since Spark still logs after it.

    Spark sends the traceback of a Python job to stdout, which the parent does
    not search. So the text of ``exc``, Java's included, is searched here.
    """
    failure = describe(exc, os.environ)
    error_type, message = failure.error_type, failure.message
    if error_type in _VAGUE:
        scan = SparkScan()
        for line in "".join(traceback.format_exception(exc)).splitlines():
            scan.feed(line)
        found, detail = scan.cause(1)
        if found != "spark_error":
            error_type, message = found, f"{message}: {detail}"
    cause = {"error_type": error_type, "message": message, "dataset": failure.dataset}
    part = path.with_suffix(".part")
    with suppress(OSError):  # a full disk must not hide the job's own error
        part.write_text(json.dumps(cause), encoding="utf-8")
        part.replace(path)


def left_cause(path: Path) -> dict[str, str]:
    """In the parent: what the job left, if it could."""
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


def job_cause(status: int, left: Mapping[str, str]) -> tuple[str, str]:
    """Error type and message: what the job ``left``, unless Spark says more."""
    error_type, message = left.get("error_type", ""), left.get("message", "")
    if error_type == "unexpected" and _killed(int(status)):
        # The Python part outlived Spark and only saw that it was gone.
        error_type = message = ""
    if error_type in _VAGUE:
        found, detail = spark_cause(status)
        if not error_type or found != "spark_error":
            error_type = found
        text = message or f"the Spark job ended with status {int(status)}"
        message = ": ".join(filter(None, (text, detail)))
    return error_type, message


# -- running a child --------------------------------------------------------

# A process that a child left behind can hold its error stream open.
STREAM_GRACE_SECONDS = 5.0


class _Copier(threading.Thread):
    """Copies a child's error stream to ours, unchanged, and scans it."""

    def __init__(self, stream: IO[bytes], scan: SparkScan) -> None:
        super().__init__(daemon=True)
        self._stream = stream
        self._scan = scan
        # Reentrant: the SIGTERM handler may interrupt ``silence`` itself.
        self._lock = threading.RLock()
        self._silent = False
        self._mid_line = False
        self._rest = b""

    def run(self) -> None:
        while chunk := os.read(self._stream.fileno(), 65536):
            with self._lock:
                if not self._silent:
                    try:
                        _write_all(chunk)
                        self._mid_line = not chunk.endswith(b"\n")
                    except OSError:
                        # Our stderr is gone. Keep reading: a full pipe would
                        # stop the child for ever.
                        self._silent = True
            self._feed(chunk)
        self._scan.feed(self._rest.decode("utf-8", "replace"))

    def _feed(self, chunk: bytes) -> None:
        *lines, rest = (self._rest + chunk).split(b"\n")
        for line in lines:
            self._scan.feed(line[:_LINE_LIMIT].decode("utf-8", "replace"))
        self._rest = rest[:_LINE_LIMIT]

    def silence(self) -> None:
        """Copy nothing more; end a line that was left open."""
        with self._lock:
            if not self._silent and self._mid_line:
                _write_all(b"\n")
            self._silent = True


_copiers: list[_Copier] = []


def silence_children() -> None:
    """After this, no child's error stream is copied: the failure line is last."""
    for copier in list(_copiers):
        copier.silence()


def _write_all(data: bytes) -> None:
    view = memoryview(data)
    while view:
        view = view[os.write(2, view) :]


def run_process(
    command: Sequence[str], env: Mapping[str, str], scan: SparkScan | None = None
) -> ExitStatus:
    """Run ``command`` without a shell; copy and scan its error stream."""
    sys.stdout.flush()
    sys.stderr.flush()
    scan = scan or SparkScan()
    process = subprocess.Popen(list(command), env=dict(env), stderr=subprocess.PIPE)
    assert process.stderr is not None
    copier = _Copier(process.stderr, scan)
    _copiers.append(copier)
    copier.start()
    try:
        process.wait()
    except BaseException:
        process.kill()
        process.wait()
        raise
    copier.join(STREAM_GRACE_SECONDS)
    if not copier.is_alive():
        _copiers.remove(copier)
        process.stderr.close()
    status = ExitStatus(process.returncode)
    status.scan = scan
    return status


# -- Trino errors inside dbt's text -----------------------------------------

_TRINO_TYPES = {
    "USER_ERROR": "trino_user_error",
    "INSUFFICIENT_RESOURCES": "trino_resources",
    "EXTERNAL": "trino_external",
    "INTERNAL_ERROR": "trino_internal",
}
# Trino's StandardErrorCode names worth repeating; another name is left out.
_TRINO_NAMES = frozenset(
    {
        "ADMINISTRATIVELY_KILLED",
        "CLUSTER_OUT_OF_MEMORY",
        "COLUMN_NOT_FOUND",
        "COLUMN_TYPE_UNKNOWN",
        "CONSTRAINT_VIOLATION",
        "DIVISION_BY_ZERO",
        "EXCEEDED_CPU_LIMIT",
        "EXCEEDED_GLOBAL_MEMORY_LIMIT",
        "EXCEEDED_LOCAL_MEMORY_LIMIT",
        "EXCEEDED_TIME_LIMIT",
        "GENERIC_INSUFFICIENT_RESOURCES",
        "GENERIC_INTERNAL_ERROR",
        "GENERIC_USER_ERROR",
        "HIVE_METASTORE_ERROR",
        "ICEBERG_CATALOG_ERROR",
        "ICEBERG_COMMIT_ERROR",
        "ICEBERG_FILESYSTEM_ERROR",
        "ICEBERG_INVALID_METADATA",
        "ICEBERG_MISSING_METADATA",
        "INVALID_CAST_ARGUMENT",
        "INVALID_FUNCTION_ARGUMENT",
        "MERGE_TARGET_ROW_MULTIPLE_MATCHES",
        "MISMATCHED_COLUMN_ALIASES",
        "MISSING_COLUMN_NAME",
        "NO_NODES_AVAILABLE",
        "NUMERIC_VALUE_OUT_OF_RANGE",
        "PERMISSION_DENIED",
        "SCHEMA_NOT_FOUND",
        "SERVER_SHUTTING_DOWN",
        "SERVER_STARTING_UP",
        "SUBQUERY_MULTIPLE_ROWS",
        "SYNTAX_ERROR",
        "TABLE_NOT_FOUND",
        "TYPE_MISMATCH",
        "TOO_MANY_REQUESTS_FAILED",
    }
)
# Names that say more than their Trino type.
_TRINO_NAME_TYPES = {
    "EXCEEDED_TIME_LIMIT": "trino_timeout",
    "EXCEEDED_CPU_LIMIT": "trino_timeout",
    "SERVER_SHUTTING_DOWN": "trino_unavailable",
    "SERVER_STARTING_UP": "trino_unavailable",
}
# What a query says when Trino, while it stops, closes the Iceberg catalog under
# it. Its name is GENERIC_INTERNAL_ERROR.
_TRINO_CLOSED = "Cannot get a client from a closed pool"
_TRINO_ERROR = re.compile(r"Trino\w*Error\(type=([A-Z_]+), name=([A-Z0-9_]+),")
_TRINO_DOWN = (
    "TrinoConnectionError",
    "Max retries exceeded",
    "Failed to establish a new connection",
    "NameResolutionError",
    "RemoteDisconnected",
    "Connection aborted",
    "Connection refused",
)


def trino_type(name: str, error_type: str, text: str = "") -> str:
    """Our error type for Trino's ``errorName``, ``errorType`` and message."""
    if error_type == "INTERNAL_ERROR" and _TRINO_CLOSED in text:
        return "trino_unavailable"
    return _TRINO_NAME_TYPES.get(name) or _TRINO_TYPES.get(error_type, "trino_internal")


def _trino_in(text: str) -> tuple[str, str] | None:
    found = _TRINO_ERROR.search(text)
    if found and found[1] in _TRINO_TYPES:
        name = found[2] if found[2] in _TRINO_NAMES else found[1]
        kind = trino_type(name, found[1], text)
        if kind == "trino_unavailable" and _TRINO_CLOSED in text:
            return kind, "Trino stopped during the query"
        return kind, f"Trino {name}"
    if re.search(r"\berror 40[13]\b", text):
        return "trino_login", "Trino refused the login"
    if any(word in text for word in _TRINO_DOWN) or re.search(
        r"\berror 50[234]\b", text
    ):
        return "trino_unavailable", "cannot connect to Trino"
    return None


# -- dbt --------------------------------------------------------------------

_COMPILE = ("Compilation Error", "Parsing Error", "Env var required")
# "Compilation Error in model x (path)", and for a missing ref
# "Compilation Error\n  Model 'model.project.x' (path) depends on ...".
_NODE = re.compile(
    r"\bError in (model|test|macro|snapshot|unit_test) ([A-Za-z0-9_]+) "
    r"|\bError\n +Model '(model)\.\w+\.([A-Za-z0-9_]+)' "
)


@dataclass(frozen=True, slots=True)
class DbtFailure:
    """Why dbt stopped. ``schema`` and ``model`` name the node it is read from."""

    error_type: str
    detail: str
    schema: str = ""
    model: str = ""


class DbtRun:
    """One dbt call: what it left in ``target`` and what it added to the log.

    ``run_results.json`` of an earlier attempt is deleted first. dbt does not
    write the file when it stops before the first node, and a retry would
    otherwise report the models of the attempt before it.
    """

    def __init__(self, work: Path, project: Path) -> None:
        self.results = work / "dbt-target" / "run_results.json"
        self._manifest = work / "dbt-target" / "manifest.json"
        self._log = work / "dbt-logs" / "dbt.log"
        self._project = project
        self.results.unlink(missing_ok=True)
        self._start = self._log.stat().st_size if self._log.is_file() else 0

    def failure(self, status: int) -> DbtFailure:
        failed = [
            item
            for item in _json(self.results).get("results") or ()
            if isinstance(item, dict)
            and item.get("status") in {"error", "fail", "runtime error"}
        ]
        if failed:
            return self._node_failure(failed)
        return self._stopped(status)

    def _node_failure(self, failed: list[dict[str, Any]]) -> DbtFailure:
        # A Trino that is gone explains the other errors, whichever came first.
        first = next((item for item in failed if _lost_trino(item)), failed[0])
        node_id = str(first.get("unique_id", ""))
        kind, _, rest = node_id.partition(".")
        parts = [*rest.split("."), ""]
        # test.<package>.<name>.<hash>, unit_test.<package>.<model>.<name>
        name = parts[2] if kind == "unit_test" else parts[1]
        manifest = _json(self._manifest)
        nodes = manifest.get("nodes") or {}
        node = (manifest.get("unit_tests") or {}).get(node_id) or nodes.get(node_id)
        node = node or {}
        if kind != "model":
            parents = (node.get("depends_on") or {}).get("nodes") or [""]
            node = nodes.get(node.get("attached_node") or parents[0]) or {}
        others = f" and {len(failed) - 1} more" if len(failed) > 1 else ""
        label = f"dbt {kind.replace('_', ' ')} {name}{others}"
        if first["status"] == "fail":
            rows = first.get("failures")
            # A unit test counts itself, not rows.
            counted = isinstance(rows, int) and kind == "test"
            count = f" with {rows} rows" if counted else ""
            error_type, detail = "dbt_test_failed", f"{label} failed{count}"
        else:
            error_type, reason = _dbt_error(str(first.get("message") or ""))
            detail = f"{label}: {reason}"
        return DbtFailure(
            error_type,
            detail,
            schema=str(node.get("schema") or ""),
            model=str(node.get("name") or (name if kind == "model" else "")),
        )

    def _stopped(self, status: int) -> DbtFailure:
        """dbt ended before a node ran: the reason is only in its log."""
        text = self._logged_error()
        if not text:
            return DbtFailure("dbt_error", _killed(status))
        error_type, reason = _dbt_error(text)
        node = _NODE.search("\n".join(text.split("\n", 2)[:2]))
        kind = node and (node[1] or node[3])
        name = node and (node[2] or node[4])
        if not name or not any(self._project.glob(f"**/{name}.*")):
            return DbtFailure(error_type, reason)
        return DbtFailure(
            error_type,
            f"dbt {kind} {name}: {reason}",
            model=name if kind == "model" else "",
        )

    def _logged_error(self) -> str:
        """The last error dbt logged in this call."""
        if not self._log.is_file():
            return ""
        # A smaller file was rotated by dbt, so all of it is this call's.
        start = self._start if self._log.stat().st_size >= self._start else 0
        text = ""
        with self._log.open("rb") as log:
            log.seek(start)
            for line in log:
                if b"MainEncounteredError" not in line:
                    continue
                try:
                    event = json.loads(line)
                    text = str(event["data"]["exc"])
                except (ValueError, KeyError, TypeError):
                    continue
        return text.strip()


def _lost_trino(item: Mapping[str, Any]) -> bool:
    if item["status"] == "fail":  # a test that ran
        return False
    return _dbt_error(str(item.get("message") or ""))[0] == "trino_unavailable"


def _dbt_error(text: str) -> tuple[str, str]:
    trino = _trino_in(text)
    if trino is not None:
        return trino
    first = text.split("\n", 1)[0]
    word = next((word for word in _COMPILE if word in first), "")
    if word:
        return "dbt_compile", word
    word = next(
        (w for w in ("Database Error", "Runtime Error") if first.startswith(w)), ""
    )
    return "dbt_error", word or "dbt error"


def _json(path: Path) -> dict[str, Any]:
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return loaded if isinstance(loaded, dict) else {}
