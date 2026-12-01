from datetime import datetime, timedelta, timezone

import pytest

from src.common.timestamp import ensure_utc, parse_iso8601, to_iso8601, utc_now


def test_utc_now_is_aware() -> None:
    value = utc_now()
    assert value.tzinfo is not None
    assert value.utcoffset() == timedelta(0)


def test_zulu_and_offset_parse_to_utc() -> None:
    parsed = parse_iso8601("2026-11-27T07:16:00Z")
    assert to_iso8601(parsed) == "2026-11-27T07:16:00Z"
    shifted = parse_iso8601("2026-11-27T14:16:00+07:00")
    assert to_iso8601(shifted) == "2026-11-27T07:16:00Z"


def test_naive_timestamp_is_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        ensure_utc(datetime(2026, 11, 27, 7, 16, 0))
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_iso8601("2026-11-27T07:16:00")


def test_ensure_utc_converts_other_zones() -> None:
    local = datetime(2026, 11, 27, 14, 16, tzinfo=timezone(timedelta(hours=7)))
    assert to_iso8601(local) == "2026-11-27T07:16:00Z"
