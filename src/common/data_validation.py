"""Small validation helpers shared by later ingestion and streaming code.

This module checks shape and timestamps. It does not call external services.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from src.common.timestamp import ensure_utc, parse_iso8601


class ValidationError(Exception):
    def __init__(self, errors: list[str]) -> None:
        self.errors = errors
        super().__init__("; ".join(errors))


def validate_record(
    record: Mapping[str, Any],
    required_fields: Sequence[str],
    timestamp_fields: Sequence[str] = (),
) -> None:
    if not isinstance(record, Mapping):
        raise ValidationError(["Record must be a mapping."])

    errors: list[str] = []
    for field in required_fields:
        value = record.get(field)
        if value is None or value == "":
            errors.append(f"Missing required field: {field}")

    for field in timestamp_fields:
        if field not in record or record[field] is None:
            continue
        errors.extend(_timestamp_errors(field, record[field]))

    if errors:
        raise ValidationError(errors)


def _timestamp_errors(field: str, value: Any) -> list[str]:
    try:
        if isinstance(value, datetime):
            ensure_utc(value)
        elif isinstance(value, str):
            parse_iso8601(value)
        else:
            return [f"{field} must be an ISO-8601 string or a datetime."]
    except ValueError as exc:
        return [f"{field}: {exc}"]
    return []
