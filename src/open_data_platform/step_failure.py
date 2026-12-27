"""The one log line a failed step ends with (ODP-54).

Format, fields and error types: ``docs/architecture/failure-log.md``.

The line never repeats text written by another system. Spark, Trino, dbt and
PostgreSQL quote row values in their errors, often on the first line. A
message has two sources only:

1. The text of the platform's own exceptions, written in this repository,
   after a filter for CPF, e-mail and the values of secret variables.
2. For everything else, a phrase built here from codes and names: a SQLSTATE,
   an S3 error code, the class of an exception, and words on fixed lists.

:func:`describe` is a pure function of the exception, so the log line and
``lakehouse_state.step_runs`` hold the same type and message.
"""

from __future__ import annotations

import errno
import json
import os
import re
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import PurePath
from urllib.parse import quote, quote_plus

from open_data_platform.secret_env import secret_values

ERROR_TYPES = frozenset(
    {
        # Spark
        "spark_out_of_memory",
        "spark_disk_full",
        "spark_bad_value",
        "spark_missing_object",
        "spark_storage",
        "spark_catalog",
        "spark_error",
        # Trino
        "trino_unavailable",
        "trino_login",
        "trino_timeout",
        "trino_user_error",
        "trino_resources",
        "trino_external",
        "trino_internal",
        # dbt; a model that Trino refused gets the Trino value
        "dbt_compile",
        "dbt_test_failed",
        "dbt_error",
        # Kafka, the stream service only
        "kafka_unavailable",
        "kafka_data_loss",
        "kafka_error",
        # S3
        "s3_unavailable",
        "s3_access_denied",
        "s3_not_found",
        "s3_error",
        # PostgreSQL
        "postgres_unavailable",
        "postgres_login",
        "postgres_error",
        # Platform
        "check_failed",
        "blocked_by_check",
        "input_rejected",
        "drop_overdue",
        "volume_drop",
        "stream_stale",
        "configuration",
        "terminated",
        "unexpected",
    }
)

MESSAGE_LIMIT = 500

# The file that says a step wrote its line. The Airflow wrapper names it here and
# writes a line itself when the step ends without one (ODP-219).
LINE_FILE = "ODP_FAILURE_LINE_FILE"

_BARE_VALUE = re.compile(r"[A-Za-z0-9._-]+")
_CPF = re.compile(r"(?<!\d)\d{3}\.?\d{3}\.?\d{3}-?\d{2}(?!\d)")
# Tried only where a word begins: from every character of a long word it would
# take seconds. One word can hold several: ``a@x.com/b@y.com``.
_WORD = r"[^\s@'\"<>()=,;:]"
_EMAIL = re.compile(rf"(?<!{_WORD})(?:{_WORD}+@{_WORD}+\.[A-Za-z]{{2,}})+")
# ``password=x``, ``"secret_key": "x"``. Kafka prints ``null`` for one not set.
_NAMED = re.compile(
    r"((?:passw(?:or)?d|secret|token|access[._-]?key)[\w.-]{0,40}[\\\"']{0,3}"
    r"\s{0,8}[=:]\s{0,8}[\\\"']{0,3})(?!null(?:[\s,;]|$))[^\s\\\"',;&]+",
    re.IGNORECASE,
)
# A ``KeyError`` prints its key, which is a row value when the failing lookup
# was not of a setting. Only a platform variable name is repeated.
_SETTING = re.compile(
    r"(?:ODP|POSTGRES|MINIO|ICEBERG|AIRFLOW|DBT|KAFKA)_[A-Z0-9_]+", re.ASCII
)


class StepError(RuntimeError):
    """An error the platform raises itself, with text written in this repo.

    ``failure_type`` is one of :data:`ERROR_TYPES` when the raiser knows the
    cause. ``failure_detail`` names it, from codes and fixed words only.
    """

    def __init__(
        self, message: str = "", *, failure_type: str = "", failure_detail: str = ""
    ) -> None:
        super().__init__(message)
        if failure_type and failure_type not in ERROR_TYPES:
            msg = f"unknown error type: {failure_type}"
            raise ValueError(msg)
        self.failure_type = failure_type
        self.failure_detail = failure_detail


# What an own exception means when nothing in its chain says more. A subclass
# means the same.
_CLASS_TYPES = {
    "ArtifactPublishError": "check_failed",
    "BronzeError": "input_rejected",
    "QuarantineStageError": "input_rejected",
    "ContractError": "configuration",
    # A contract or policy that Silver SQL cannot be built from.
    "SilverError": "configuration",
    "TrinoAuthError": "configuration",
    # Landing and the telemetry steps (ODP-219).
    "DropRejected": "input_rejected",
    "DropOverdue": "drop_overdue",
    "DropNotReady": "drop_overdue",
    "LandingError": "configuration",
    "StreamStale": "stream_stale",
    "TelemetryBronzeError": "configuration",
    "TelemetrySilverError": "configuration",
}


@dataclass(frozen=True, slots=True)
class Failure:
    """The fields of the line. An empty field does not apply and is left out."""

    error_type: str
    message: str
    run_id: str = ""
    step: str = ""
    layer: str = ""
    source_id: str = ""
    dataset: str = ""

    def line(self) -> str:
        fields = (
            ("run_id", self.run_id),
            ("step", self.step),
            ("layer", self.layer),
            ("source_id", self.source_id),
            ("dataset", self.dataset),
            ("error_type", self.error_type),
            ("message", self.message),
        )
        return "event=step_failed " + " ".join(
            f"{name}={_value(value)}" for name, value in fields if value
        )


def _value(value: str) -> str:
    return value if _BARE_VALUE.fullmatch(value) else json.dumps(value)


# -- writing it ---------------------------------------------------------------


def write_line(failure: Failure) -> None:
    """The line, last on stderr."""
    sys.stdout.flush()
    print(failure.line(), file=sys.stderr, flush=True)
    line_written()


def line_written() -> None:
    """Tell the Airflow wrapper that this step wrote its line."""
    path = os.environ.get(LINE_FILE)
    if path:
        with suppress(OSError):
            os.close(os.open(path, os.O_CREAT | os.O_WRONLY, 0o600))


def report(
    exc: BaseException,
    *,
    step: str,
    layer: str = "",
    source_id: str = "",
    dataset: str = "",
    run_id: str = "",
) -> None:
    """Write the line of a step that ``exc`` ended.

    The caller has printed an own error in full. Of any other, only the places
    are printed: its text can quote a value.
    """
    sys.stdout.flush()
    if not _is_own(exc):
        print(frames(exc), file=sys.stderr)
    failure = describe(
        exc, os.environ, run_id=run_id or current_run_id(), step=step, layer=layer
    )
    write_line(
        replace(
            failure,
            source_id=failure.source_id or source_id,
            dataset=failure.dataset or dataset,
        )
    )


def current_run_id() -> str:
    """The Airflow run id, which Airflow gives its tasks; by hand, the time."""
    return os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") or (
        f"make-{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    )


# -- which dataset a step was working on ------------------------------------

_working_on: list[tuple[str, str]] = []


@contextmanager
def working_on(source_id: str, dataset: str = "") -> Iterator[None]:
    """Name the dataset for a failure inside the block, SIGTERM included."""
    _working_on.append((source_id, dataset))
    try:
        yield
    except BaseException as exc:
        if _dataset_of(exc) is None:
            exc.failure_dataset = (source_id, dataset)  # type: ignore[attr-defined]
        raise
    finally:
        _working_on.pop()


def current_dataset() -> tuple[str, str]:
    return _working_on[-1] if _working_on else ("", "")


def _dataset_of(exc: BaseException) -> tuple[str, str] | None:
    for item in _chain(exc):
        found = getattr(item, "failure_dataset", None)
        if found is not None:
            return found
    return None


# -- from an exception to a type and a message ------------------------------


def describe(
    exc: BaseException,
    env: Mapping[str, str],
    *,
    run_id: str = "",
    step: str = "",
    layer: str = "",
) -> Failure:
    """What ``exc`` is, without any text another system wrote.

    The type comes from the deepest exception in the chain that is known, so
    a wrapper does not hide the cause.
    """
    chain = list(_chain(exc))
    error_type, detail = "", ""
    for item in reversed(chain):
        error_type, detail = _known(item)
        if error_type:
            break
    else:
        error_type, detail = _unknown(chain)
    text = next(
        (
            line
            for item in chain
            if _is_own(item) and (line := safe_text(str(item), env))
        ),
        "",
    )
    detail = safe_text(detail, env)
    message = text if detail in text else ": ".join(filter(None, (text, detail)))
    source_id, dataset = _dataset_of(exc) or ("", "")
    return Failure(
        error_type=error_type,
        message=message[:MESSAGE_LIMIT],
        run_id=run_id,
        step=step,
        layer=layer,
        source_id=source_id,
        dataset=dataset,
    )


class Mask:
    """Replaces the secrets of ``env``, CPFs and e-mails in a text.

    A secret is found as it is, JSON-escaped and URL-encoded, and any value
    after a name like ``password=``. ``longest`` is the longest of these forms.
    """

    def __init__(self, env: Mapping[str, str]) -> None:
        self._names: dict[str, str] = {}
        for name, value in secret_values(env).items():
            for form in (
                value,
                json.dumps(value)[1:-1],
                quote(value),
                quote(value, safe=""),
                quote_plus(value),
            ):
                self._names.setdefault(form, name)
        # The longest first: one secret can be the beginning of another.
        forms = sorted(self._names, key=len, reverse=True)
        self.longest = len(forms[0]) if forms else 0
        self._forms = re.compile("|".join(map(re.escape, forms)) or r"(?!)")

    def __call__(self, text: str) -> str:
        text = self._forms.sub(lambda found: f"[{self._names[found[0]]}]", text)
        text = _NAMED.sub(r"\1[secret]", text)
        return _EMAIL.sub("[email]", _CPF.sub("[cpf]", text))


def safe_text(text: str, env: Mapping[str, str]) -> str:
    """First non-empty line of the platform's own ``text``, filtered."""
    text = Mask(env)(text)
    return next((line.strip() for line in text.splitlines() if line.strip()), "")


def frames(exc: BaseException) -> str:
    """The traceback without messages or source lines: classes and places."""
    lines: list[str] = []
    for item in reversed(list(_chain(exc))):
        trace = item.__traceback__
        while trace is not None:
            code = trace.tb_frame.f_code
            lines.append(f"  {code.co_filename}:{trace.tb_lineno} in {code.co_name}")
            trace = trace.tb_next
        lines.append(type(item).__name__)
    return "\n".join(lines)


def _chain(exc: BaseException) -> Iterator[BaseException]:
    """``exc`` and what caused it, outermost first."""
    seen: set[int] = set()
    item: BaseException | None = exc
    while item is not None and id(item) not in seen:
        seen.add(id(item))
        yield item
        item = item.__cause__ or (
            None if item.__suppress_context__ else item.__context__
        )


def _is_own(exc: BaseException) -> bool:
    """Defined in this repository. ``python -m`` names its module __main__."""
    module = type(exc).__module__
    return module == "__main__" or module.startswith("open_data_platform.")


def _known(exc: BaseException) -> tuple[str, str]:
    failure_type = getattr(exc, "failure_type", "")
    if failure_type and _is_own(exc):
        return failure_type, getattr(exc, "failure_detail", "") or str(exc)
    roots = {cls.__module__.partition(".")[0] for cls in type(exc).__mro__}
    if "psycopg" in roots:
        return _postgres(exc)
    if roots & {"botocore", "boto3"}:
        return _s3(exc)
    if isinstance(exc, KeyError):
        key = exc.args[0] if exc.args else None
        if isinstance(key, str) and _SETTING.fullmatch(key):
            return "configuration", f"environment variable {key} is not set"
    if isinstance(exc, KeyboardInterrupt):
        return "terminated", "interrupted"
    return "", ""


def _unknown(chain: list[BaseException]) -> tuple[str, str]:
    for item in chain:
        for cls in type(item).__mro__ if _is_own(item) else ():
            if cls.__name__ in _CLASS_TYPES:
                return _CLASS_TYPES[cls.__name__], ""
    item = chain[-1]
    if _is_own(item) and str(item).strip():
        return "unexpected", ""
    detail = type(item).__name__
    if isinstance(item, OSError) and item.errno in errno.errorcode:
        detail += f" {errno.errorcode[item.errno]}"
    return "unexpected", detail + _place(item)


def _place(exc: BaseException) -> str:
    """The last line of this repository's code that the exception crossed."""
    place = ""
    trace = exc.__traceback__
    while trace is not None:
        path = PurePath(trace.tb_frame.f_code.co_filename)
        if "open_data_platform" in path.parts:
            place = f" at {path.name}:{trace.tb_lineno}"
        trace = trace.tb_next
    return place


_POSTGRES_LOGIN = ("password authentication failed", "no password supplied")
_POSTGRES_DOWN = (
    "connection refused",
    "failed to resolve host",
    "could not translate host name",
    "timeout expired",
    "server closed the connection",
    "the connection is closed",
    "connection is bad",
    "the database system is",
)


def _postgres(exc: BaseException) -> tuple[str, str]:
    """By SQLSTATE. A failed connection has none, only libpq's fixed phrases:
    they decide the type and are not repeated."""
    name = type(exc).__name__
    state = getattr(exc, "sqlstate", None)
    if isinstance(state, str) and re.fullmatch(r"[0-9A-Z]{5}", state):
        detail = f"PostgreSQL {name}, SQLSTATE {state}"
        if state.startswith("28"):
            return "postgres_login", detail
        if state.startswith(("08", "57P")) or state == "53300":
            return "postgres_unavailable", detail
        return "postgres_error", detail
    text = str(exc).lower()
    if any(phrase in text for phrase in _POSTGRES_LOGIN):
        return "postgres_login", "PostgreSQL refused the login"
    if any(phrase in text for phrase in _POSTGRES_DOWN):
        return "postgres_unavailable", "cannot connect to PostgreSQL"
    return "postgres_error", f"PostgreSQL {name}"


_S3_CODES = {
    "AccessDenied": "s3_access_denied",
    "InvalidAccessKeyId": "s3_access_denied",
    "SignatureDoesNotMatch": "s3_access_denied",
    "ExpiredToken": "s3_access_denied",
    "401": "s3_access_denied",
    "403": "s3_access_denied",
    "NoSuchKey": "s3_not_found",
    "NoSuchBucket": "s3_not_found",
    "NotFound": "s3_not_found",
    "404": "s3_not_found",
    "ServiceUnavailable": "s3_unavailable",
    "SlowDown": "s3_unavailable",
    "RequestTimeout": "s3_unavailable",
    "500": "s3_unavailable",
    "502": "s3_unavailable",
    "503": "s3_unavailable",
    "504": "s3_unavailable",
}
_S3_DOWN = frozenset(
    {
        "ConnectTimeoutError",
        "ConnectionClosedError",
        "ConnectionError",
        "EndpointConnectionError",
        "ReadTimeoutError",
    }
)


def _s3(exc: BaseException) -> tuple[str, str]:
    name = type(exc).__name__
    if any(cls.__name__ in _S3_DOWN for cls in type(exc).__mro__):
        return "s3_unavailable", f"S3 {name}"
    if name in {"NoCredentialsError", "PartialCredentialsError"}:
        return "configuration", f"S3 {name}"
    response = getattr(exc, "response", None)
    error = response.get("Error") if isinstance(response, dict) else None
    code = str(error.get("Code", "")) if isinstance(error, dict) else ""
    if code in _S3_CODES:
        return _S3_CODES[code], f"S3 {code}"
    return "s3_error", f"S3 {name}"
