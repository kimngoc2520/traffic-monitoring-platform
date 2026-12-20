from pathlib import Path

import pytest

from src.common.config import ConfigurationError, load_settings
from src.common.constants import POLL_INTERVAL_SECONDS, PREDICTION_TARGET_FIELD


def test_repository_settings_match_architecture(
    config_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("LOG_LEVEL", raising=False)
    settings = load_settings(config_dir, load_env_file=False)

    assert settings.name == "traffic-monitoring-platform"
    assert settings.timezone == "UTC"
    assert settings.polling_interval_seconds == POLL_INTERVAL_SECONDS
    assert settings.prediction_target == PREDICTION_TARGET_FIELD
    assert settings.prediction_horizons_minutes == (10, 20, 30)
    assert settings.congestion.ewma_enabled is True
    assert settings.congestion.speed_ratio_threshold is None
    assert settings.congestion.ewma_span is None
    assert settings.buckets == {"bronze": "bronze", "silver": "silver", "gold": "gold"}
    assert settings.tomtom_api_key_env == "TOMTOM_API_KEY"
    assert settings.tomtom_base_url == "https://api.tomtom.com"
    assert len(settings.locations) == 4
    assert all(location.coordinates_status == "provided" for location in settings.locations)
    assert [(location.latitude, location.longitude) for location in settings.locations] == [
        (10.8013067666529, 106.662268638611),
        (10.777768, 106.682020),
        (10.7899088890498, 106.689380407333),
        (10.8490751291612, 106.774283051491),
    ]


def test_placeholder_api_key_is_rejected(config_dir: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TOMTOM_API_KEY", "YOUR_TOMTOM_API_KEY")
    settings = load_settings(config_dir, load_env_file=False)
    with pytest.raises(ConfigurationError):
        settings.require_tomtom_api_key()


def test_yaml_api_key_is_rejected(tmp_path: Path, config_dir: Path) -> None:
    for name in ("app.yaml", "locations.yaml"):
        (tmp_path / name).write_text(
            (config_dir / name).read_text(encoding="utf-8"), encoding="utf-8"
        )
    secret_yaml = "\n".join(
        [
            "tomtom:",
            "  base_url: https://api.tomtom.com",
            "  api_key_env: TOMTOM_API_KEY",
            "  api_key: secret",
            "",
        ]
    )
    (tmp_path / "tomtom.yaml").write_text(secret_yaml, encoding="utf-8")
    with pytest.raises(ConfigurationError, match="Do not store TomTom credentials"):
        load_settings(tmp_path, load_env_file=False)
