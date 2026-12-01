from datetime import UTC, datetime

import pytest

from src.common.constants import TIMESTAMP_FIELDS
from src.common.data_validation import ValidationError, validate_record


def _record() -> dict[str, str]:
    moment = "2026-11-27T07:16:00Z"
    return {field: moment for field in TIMESTAMP_FIELDS}


def test_valid_record_passes() -> None:
    validate_record(_record(), TIMESTAMP_FIELDS, TIMESTAMP_FIELDS)


def test_missing_field_is_reported() -> None:
    record = _record()
    record["event_ts"] = ""
    with pytest.raises(ValidationError) as captured:
        validate_record(record, TIMESTAMP_FIELDS, TIMESTAMP_FIELDS)
    assert any("event_ts" in error for error in captured.value.errors)


def test_naive_and_non_string_timestamps_fail() -> None:
    record = _record()
    record["fetched_ts"] = datetime(2026, 11, 27, 7, 16, 0)
    record["ingest_ts"] = "not-a-timestamp"
    with pytest.raises(ValidationError) as captured:
        validate_record(record, TIMESTAMP_FIELDS, TIMESTAMP_FIELDS)
    joined = " ".join(captured.value.errors)
    assert "fetched_ts" in joined
    assert "ingest_ts" in joined


def test_aware_datetime_passes() -> None:
    record = _record()
    record["scheduled_ts"] = datetime(2026, 11, 27, 7, 16, tzinfo=UTC)
    validate_record(record, TIMESTAMP_FIELDS, ("scheduled_ts",))
