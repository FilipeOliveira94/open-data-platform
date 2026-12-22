"""The parse rule of ``timestamp`` and ``date`` contract fields (ODP-158).

Landing, Silver (Spark) and the Silver checks (Trino) share the patterns
below, so a value that contract validation accepts always parses in Silver,
and a value it rejects is NULL there. A pattern fixes the shape and the range
of each time and offset part; whether the calendar has the day (no
2026-02-30) is checked by ``parses`` in Python and by the parse itself in SQL.
"""

from __future__ import annotations

import re
from datetime import date
from enum import Enum
from functools import lru_cache

# In SQL text, so no backslash: Spark string literals treat it as an escape.
# ``_END`` is the end of the text. ``$`` also matches before a last newline.
_DAY = "(?!0000)[0-9]{4}-[0-9]{2}-[0-9]{2}"
_TIME = "([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]"
_FRACTION = "([.][0-9]{1,6})?"
# Up to 14:00, the widest offset in use. Spark reads up to 18:00, but Trino
# fails the whole statement past 14:00, also inside ``try``.
_OFFSET = "(Z|[+-](0[0-9]|1[0-3]):[0-5][0-9]|[+-]14:00)"
_END = "(?![0-9]|[^0-9])"

DATE_PATTERN = f"^{_DAY}{_END}"
_ISO_OFFSET_PATTERN = f"^{_DAY}T{_TIME}{_FRACTION}{_OFFSET}{_END}"


class TimestampStyle(Enum):
    """How one source writes its timestamps."""

    # ``2017-10-02 10:56:33``, no fraction and no offset.
    OLIST_CSV = "olist_csv"
    # ISO-8601, up to six fraction digits, with an offset or ``Z``.
    ISO = "iso"
    # ODP-149: the same text as ISO, for the drop tables. Silver never reads a
    # value without an offset as UTC or as local time.
    OFFSET_REQUIRED = "offset_required"


TIMESTAMP_PATTERNS: dict[TimestampStyle, str] = {
    TimestampStyle.OLIST_CSV: f"^{_DAY} {_TIME}{_END}",
    TimestampStyle.ISO: _ISO_OFFSET_PATTERN,
    TimestampStyle.OFFSET_REQUIRED: _ISO_OFFSET_PATTERN,
}

SOURCE_STYLES: dict[str, TimestampStyle] = {
    "bioguardia_finance": TimestampStyle.OFFSET_REQUIRED,
    "bioguardia_ops": TimestampStyle.OFFSET_REQUIRED,
    "demo_storefront": TimestampStyle.ISO,
    "dummyjson_products": TimestampStyle.ISO,
    "ibge_localidades": TimestampStyle.ISO,
    "olist_brazilian_ecommerce": TimestampStyle.OLIST_CSV,
    "olist_marketing_funnel": TimestampStyle.OLIST_CSV,
    "olist_synth_cdc": TimestampStyle.ISO,
}

_DATE_RE = re.compile(DATE_PATTERN)
_SOURCE_RES = {
    source: re.compile(TIMESTAMP_PATTERNS[style])
    for source, style in SOURCE_STYLES.items()
}


def parses(source_id: str, field_type: str, text: str) -> bool:
    """Whether the text of a ``timestamp`` or ``date`` field of a source parses.

    A source with a timestamp field needs an entry in ``SOURCE_STYLES``.
    """
    pattern = _DATE_RE if field_type == "date" else _SOURCE_RES[source_id]
    return pattern.match(text) is not None and _is_day(text[:10])


@lru_cache(maxsize=4096)
def _is_day(text: str) -> bool:
    try:
        date.fromisoformat(text)
    except ValueError:
        return False
    return True
