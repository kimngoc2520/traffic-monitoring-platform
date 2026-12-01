import pytest

from src.common.congestion_rules import is_congested_by_threshold


def test_threshold_compares_speed_ratio() -> None:
    assert is_congested_by_threshold(0.4, 0.5) is True
    assert is_congested_by_threshold(0.5, 0.5) is True
    assert is_congested_by_threshold(0.8, 0.5) is False


def test_non_numeric_values_are_rejected() -> None:
    with pytest.raises(ValueError):
        is_congested_by_threshold("slow", 0.5)  # type: ignore[arg-type]
