"""Shared speed-ratio threshold rule.

EWMA smoothing is a separate detection step and is not implemented here.
The numeric threshold is not chosen by this module. Callers pass the value
from configuration. ``configs/app.yaml`` currently leaves that value unset
because the architecture notes do not define it.

Convention until the detection task says otherwise: a segment is past the
threshold when ``speed_ratio`` is less than or equal to the threshold.
``speed_ratio`` is treated as current speed divided by free-flow speed, so a
lower value means slower traffic.
"""

from __future__ import annotations

import math


def is_congested_by_threshold(speed_ratio: float, threshold: float) -> bool:
    ratio = _finite_number("speed_ratio", speed_ratio)
    limit = _finite_number("threshold", threshold)
    return ratio <= limit


def _finite_number(name: str, value: float) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a number.") from exc
    if not math.isfinite(number):
        raise ValueError(f"{name} must be a finite number.")
    return number
