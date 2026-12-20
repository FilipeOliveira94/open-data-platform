"""ODP-98 drill D5: publish edge-case messages to a one-partition scratch topic.

Run inside the ``bioguardia-telemetry`` image (it has ``confluent-kafka``)
with the script on stdin:

    docker compose run --rm -T --no-deps --entrypoint python \
        bioguardia-telemetry - TOPIC first|more < scripts/odp_98_edge_messages.py

``first`` publishes the eleven cases, one at a time, so their offsets are 0
to 10 in this order, and prints the expected Bronze row of each as tab-separated
``offset case event_id event_time event_day sha256 key_is_null`` (``-`` for
null; event_day ``kafka`` means the UTC day of the Kafka timestamp). ``more``
publishes ten plain valid messages. All values are synthetic fixtures.
"""

from __future__ import annotations

import hashlib
import json
import os
import sys

from confluent_kafka import Producer

VALID = {
    "event_id": "DRILL-20261220-R000001",
    "schema_version": 1,
    "device_id": "DRILL",
    "stream": "readings",
    "seq": 1,
    "event_time": "2026-12-20T10:00:00.123Z",
    "gateway_time": "2026-12-20T10:00:01.000Z",
    "metrics": {"temp_c": 21.5},
}


def _json(**changes: object) -> bytes:
    body = {**VALID, **changes}
    body = {k: v for k, v in body.items() if v is not None}
    return json.dumps(body).encode()


# (case, key, value, event_id, event_time, event_day)
CASES: list[tuple[str, bytes | None, bytes | None, str, str, str]] = [
    (
        "valid",
        b"DRILL",
        _json(),
        "DRILL-20261220-R000001",
        "2026-12-20 10:00:00.123",
        "2026-12-20",
    ),
    (
        "clock_2000",
        b"DRILL",
        _json(event_id="DRILL-20261220-R000002", event_time="2000-01-01T03:00:00.000Z"),
        "DRILL-20261220-R000002",
        "2000-01-01 03:00:00",
        "2000-01-01",
    ),
    (
        "late_day",
        b"DRILL",
        _json(event_id="DRILL-20261219-R000003", event_time="2026-12-19T23:59:59.999Z"),
        "DRILL-20261219-R000003",
        "2026-12-19 23:59:59.999",
        "2026-12-19",
    ),
    (
        "no_event_time",
        b"DRILL",
        _json(event_id="DRILL-20261220-R000004", event_time=None),
        "DRILL-20261220-R000004",
        "-",
        "kafka",
    ),
    (
        "bad_event_time",
        b"DRILL",
        _json(event_id="DRILL-20261220-R000005", event_time="yesterday"),
        "DRILL-20261220-R000005",
        "-",
        "kafka",
    ),
    (
        # The pattern's SSS takes one to three fraction digits.
        "short_fraction",
        b"DRILL",
        _json(event_id="DRILL-20261220-R000010", event_time="2026-12-20T10:00:00.1Z"),
        "DRILL-20261220-R000010",
        "2026-12-20 10:00:00.100",
        "2026-12-20",
    ),
    (
        # Four digits: the legacy parser would accept it, the pattern does
        # not; try_to_timestamp gives null, it does not fail the batch.
        "long_fraction",
        b"DRILL",
        _json(
            event_id="DRILL-20261220-R000011", event_time="2026-12-20T10:00:00.1234Z"
        ),
        "DRILL-20261220-R000011",
        "-",
        "kafka",
    ),
    ("malformed_json", b"DRILL", b'{"event_id": "DRILL-X", ', "-", "-", "kafka"),
    ("not_utf8", b"DRILL", b'\xff\xfe{"event_id":"DRILL-Y"}', "-", "-", "kafka"),
    ("null_value", b"DRILL", None, "-", "-", "kafka"),
    (
        "null_key",
        None,
        _json(event_id="DRILL-20261220-R000009"),
        "DRILL-20261220-R000009",
        "2026-12-20 10:00:00.123",
        "2026-12-20",
    ),
]


def main() -> int:
    topic, mode = sys.argv[1], sys.argv[2]
    producer = Producer(
        {"bootstrap.servers": os.environ.get("ODP_KAFKA_BOOTSTRAP", "kafka:9092")}
    )
    if mode == "more":
        for n in range(10):
            producer.produce(topic, key=b"DRILL", value=_json(seq=100 + n))
            producer.flush(10)
        return 0
    for offset, (case, key, value, ident, time, day) in enumerate(CASES):
        producer.produce(topic, key=key, value=value)
        if producer.flush(10) != 0:
            print(f"message {case} not acknowledged", file=sys.stderr)
            return 1
        digest = "-" if value is None else hashlib.sha256(value).hexdigest()
        print(
            "\t".join(
                [str(offset), case, ident, time, day, digest, str(key is None).lower()]
            )
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
