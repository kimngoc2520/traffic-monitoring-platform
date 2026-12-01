"""UTC timestamp helpers.

Stored timestamps use timezone-aware UTC values. Naive datetimes are rejected
so a local clock cannot be mistaken for UTC.
"""

from __future__ import annotations

from datetime import UTC, datetime


def utc_now() -> datetime:
    return datetime.now(UTC)


def ensure_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.tzinfo.utcoffset(value) is None:
        raise ValueError("Timestamp must be timezone-aware. Naive values are not accepted.")
    return value.astimezone(UTC)


def parse_iso8601(value: str) -> datetime:
    text = value.strip()
    if not text:
        raise ValueError("Timestamp string is empty.")
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"Invalid ISO-8601 timestamp: {value}") from exc
    return ensure_utc(parsed)


def to_iso8601(value: datetime) -> str:
    utc_value = ensure_utc(value)
    return utc_value.isoformat(timespec="seconds").replace("+00:00", "Z")
