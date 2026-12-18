"""Load project YAML and environment-backed runtime settings.

API keys and passwords are read from the environment only. YAML files hold
locations, polling, prediction, and storage names.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

from src.common.constants import (
    CONFIG_DIR_ENV,
    DEFAULT_HOST_KAFKA_BOOTSTRAP_SERVERS,
    ES_URL_ENV,
    KAFKA_BOOTSTRAP_SERVERS_ENV,
    LOG_LEVEL_ENV,
    MEDALLION_LAYERS,
    MINIO_ACCESS_KEY_ENV,
    MINIO_ENDPOINT_ENV,
    MINIO_SECRET_KEY_ENV,
    MINIO_SECURE_ENV,
    R2_ENDPOINT_URL_ENV,
    R2_ACCESS_KEY_ID_ENV,
    R2_SECRET_ACCESS_KEY_ENV,
    R2_BUCKET_NAME_ENV,
    SAMPLE_RAW_BUCKET_NAME_ENV,
    DATA_LAKE_BUCKET_NAME_ENV,
    SAMPLE_DATA_LAKE_BUCKET_NAME_ENV,
    DATASET_ENV_ENV,
    PLACEHOLDER_API_KEYS,
    POLL_INTERVAL_SECONDS,
    PREDICTION_HORIZONS_MINUTES,
    PREDICTION_TARGET_FIELD,
    REQUIRED_LOCATION_COUNT,
    SPARK_CHECKPOINT_DIR_ENV,
    STORAGE_TIMEZONE,
    TOMTOM_API_KEY_ENV,
)


class ConfigurationError(Exception):
    """Raised when configuration is missing, duplicated, or inconsistent."""


@dataclass(frozen=True)
class Location:
    location_id: str
    name: str
    latitude: float | None
    longitude: float | None
    coordinates_status: str
    notes: str


@dataclass(frozen=True)
class CongestionSettings:
    speed_ratio_threshold: float | None
    ewma_enabled: bool
    ewma_span: int | None


@dataclass(frozen=True)
class AppSettings:
    name: str
    timezone: str
    polling_interval_seconds: int
    prediction_target: str
    prediction_horizons_minutes: tuple[int, ...]
    congestion: CongestionSettings
    buckets: dict[str, str]
    tomtom_base_url: str
    tomtom_api_key_env: str
    locations: tuple[Location, ...]
    log_level: str

    def require_tomtom_api_key(self) -> str:
        raw = os.environ.get(self.tomtom_api_key_env, "").strip()
        if raw.lower() in PLACEHOLDER_API_KEYS:
            raise ConfigurationError(
                f"{self.tomtom_api_key_env} is not set to a usable value. "
                "Put the key in the environment or a local .env file, not in YAML."
            )
        return raw


@dataclass(frozen=True)
class RuntimeEnv:
    kafka_bootstrap_servers: str
    minio_endpoint: str | None
    minio_access_key: str | None
    minio_secret_key: str | None
    minio_secure: bool
    elasticsearch_url: str | None
    spark_checkpoint_dir: str | None
    log_level: str
    config_dir: Path | None
    # Cloudflare R2 (them vao)
    r2_endpoint_url: str | None
    r2_access_key_id: str | None
    r2_secret_access_key: str | None
    # Selected source and destination
    raw_bucket_name: str
    data_lake_bucket_name: str
    dataset_env: str

def project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def resolve_config_dir(config_directory: Path | None = None) -> Path:
    if config_directory is not None:
        return config_directory
    override = os.environ.get(CONFIG_DIR_ENV)
    if override:
        return Path(override)
    return project_root() / "configs"


def load_settings(
    config_directory: Path | None = None,
    *,
    load_env_file: bool = True,
) -> AppSettings:
    if load_env_file:
        _load_local_env()
    directory = resolve_config_dir(config_directory)
    app_doc = _load_yaml(directory / "app.yaml")
    location_doc = _load_yaml(directory / "locations.yaml")
    tomtom_doc = _load_yaml(directory / "tomtom.yaml")

    app = _mapping(app_doc, "app", directory / "app.yaml")
    storage = _mapping(app_doc, "storage", directory / "app.yaml")
    prediction = _mapping(app, "prediction", directory / "app.yaml")
    congestion = _mapping(app, "congestion", directory / "app.yaml")
    logging_cfg = _mapping(app, "logging", directory / "app.yaml")
    buckets = _mapping(storage, "buckets", directory / "app.yaml")
    tomtom = _mapping(tomtom_doc, "tomtom", directory / "tomtom.yaml")
    _reject_embedded_secret(tomtom)

    timezone = _require_str(app, "timezone")
    if timezone != STORAGE_TIMEZONE:
        raise ConfigurationError(
            f"Storage timezone must be {STORAGE_TIMEZONE}. configs/app.yaml has {timezone!r}."
        )

    polling = _require_int(app, "polling_interval_seconds")
    if polling != POLL_INTERVAL_SECONDS:
        raise ConfigurationError(
            f"Polling interval must be {POLL_INTERVAL_SECONDS} seconds (10 minutes)."
        )

    target = _require_str(prediction, "target")
    if target != PREDICTION_TARGET_FIELD:
        raise ConfigurationError(f"Prediction target must be {PREDICTION_TARGET_FIELD}.")

    horizons = tuple(_require_int_list(prediction, "horizons_minutes"))
    if horizons != PREDICTION_HORIZONS_MINUTES:
        raise ConfigurationError("Prediction horizons must be 10, 20, and 30 minutes.")

    bucket_names = {layer: _require_str(buckets, layer) for layer in MEDALLION_LAYERS}
    locations = _load_locations(location_doc)
    level_env = _require_str(logging_cfg, "level_env")
    if level_env != LOG_LEVEL_ENV:
        raise ConfigurationError(f"Logging level environment variable must be {LOG_LEVEL_ENV}.")
    default_level = _require_str(logging_cfg, "default_level").upper()
    api_key_env = _require_str(tomtom, "api_key_env")
    if api_key_env != TOMTOM_API_KEY_ENV:
        raise ConfigurationError(f"TomTom key environment variable must be {TOMTOM_API_KEY_ENV}.")

    return AppSettings(
        name=_require_str(app, "name"),
        timezone=timezone,
        polling_interval_seconds=polling,
        prediction_target=target,
        prediction_horizons_minutes=horizons,
        congestion=CongestionSettings(
            speed_ratio_threshold=_optional_float(congestion, "speed_ratio_threshold"),
            ewma_enabled=_require_bool(congestion, "ewma_enabled"),
            ewma_span=_optional_int(congestion, "ewma_span"),
        ),
        buckets=bucket_names,
        tomtom_base_url=_require_str(tomtom, "base_url").rstrip("/"),
        tomtom_api_key_env=api_key_env,
        locations=locations,
        log_level=os.environ.get(LOG_LEVEL_ENV, default_level).upper(),
    )


def load_runtime_env(*, load_env_file: bool = True) -> RuntimeEnv:
    if load_env_file:
        _load_local_env()

    config_override = os.environ.get(CONFIG_DIR_ENV)

    # Dataset environment
    dataset_env = os.environ.get(DATASET_ENV_ENV, "sample").strip().lower()

    if dataset_env not in {"sample", "real"}:
        raise ConfigurationError(
            "DATASET_ENV must be either 'sample' or 'real'."
        )

    # Read bucket names
    real_raw_bucket = os.environ.get(
        R2_BUCKET_NAME_ENV, "traffic-raw"
    ).strip()

    sample_raw_bucket = os.environ.get(
        SAMPLE_RAW_BUCKET_NAME_ENV, "sample-raw"
    ).strip()

    real_data_lake_bucket = os.environ.get(
        DATA_LAKE_BUCKET_NAME_ENV, "real-traffic"
    ).strip()

    sample_data_lake_bucket = os.environ.get(
        SAMPLE_DATA_LAKE_BUCKET_NAME_ENV, "sample-traffic"
    ).strip()

    # Select source and destination
    if dataset_env == "sample":
        raw_bucket_name = sample_raw_bucket
        data_lake_bucket_name = sample_data_lake_bucket
    else:
        raw_bucket_name = real_raw_bucket
        data_lake_bucket_name = real_data_lake_bucket

    if not raw_bucket_name or not data_lake_bucket_name:
        raise ConfigurationError("R2 bucket names must not be empty.")

    return RuntimeEnv(
        kafka_bootstrap_servers=os.environ.get(
            KAFKA_BOOTSTRAP_SERVERS_ENV,
            DEFAULT_HOST_KAFKA_BOOTSTRAP_SERVERS,
        ),
        minio_endpoint=_blank_to_none(os.environ.get(MINIO_ENDPOINT_ENV)),
        minio_access_key=_blank_to_none(os.environ.get(MINIO_ACCESS_KEY_ENV)),
        minio_secret_key=_blank_to_none(os.environ.get(MINIO_SECRET_KEY_ENV)),
        minio_secure=_parse_bool(
            os.environ.get(MINIO_SECURE_ENV), default=False
        ),
        elasticsearch_url=_blank_to_none(os.environ.get(ES_URL_ENV)),
        spark_checkpoint_dir=_blank_to_none(
            os.environ.get(SPARK_CHECKPOINT_DIR_ENV)
        ),
        log_level=os.environ.get(LOG_LEVEL_ENV, "INFO").upper(),
        config_dir=Path(config_override) if config_override else None,

        # Cloudflare R2
        r2_endpoint_url=_blank_to_none(
            os.environ.get(R2_ENDPOINT_URL_ENV)
        ),
        r2_access_key_id=_blank_to_none(
            os.environ.get(R2_ACCESS_KEY_ID_ENV)
        ),
        r2_secret_access_key=_blank_to_none(
            os.environ.get(R2_SECRET_ACCESS_KEY_ENV)
        ),

        # Selected source and destination
        raw_bucket_name=raw_bucket_name,
        data_lake_bucket_name=data_lake_bucket_name,
        dataset_env=dataset_env,
    )

def _load_local_env() -> None:
    env_path = project_root() / ".env"
    if env_path.is_file():
        load_dotenv(env_path, override=False)


def _load_yaml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise ConfigurationError(f"Missing configuration file: {path}")
    with path.open(encoding="utf-8") as handle:
        loaded = yaml.safe_load(handle)
    if not isinstance(loaded, dict):
        raise ConfigurationError(f"Configuration file must be a mapping: {path}")
    return loaded


def _load_locations(document: dict[str, Any]) -> tuple[Location, ...]:
    raw_locations = document.get("locations")
    if not isinstance(raw_locations, list):
        raise ConfigurationError("configs/locations.yaml must contain a locations list.")
    if len(raw_locations) != REQUIRED_LOCATION_COUNT:
        raise ConfigurationError(
            f"Exactly {REQUIRED_LOCATION_COUNT} locations are required, found {len(raw_locations)}."
        )

    locations: list[Location] = []
    seen: set[str] = set()
    for item in raw_locations:
        if not isinstance(item, dict):
            raise ConfigurationError("Each location must be a mapping.")
        location_id = _require_str(item, "location_id")
        if location_id in seen:
            raise ConfigurationError(f"Duplicate location_id: {location_id}")
        seen.add(location_id)
        latitude = _optional_float(item, "latitude")
        longitude = _optional_float(item, "longitude")
        status = _require_str(item, "coordinates_status")
        if (latitude is None) != (longitude is None):
            raise ConfigurationError(f"{location_id} must set both coordinates or neither.")
        if latitude is None and status != "missing":
            raise ConfigurationError(
                f"{location_id} has no coordinates, so coordinates_status must be 'missing'."
            )
        if latitude is not None and status != "provided":
            raise ConfigurationError(
                f"{location_id} has coordinates, so coordinates_status must be 'provided'."
            )
        if latitude is not None and not -90 <= latitude <= 90:
            raise ConfigurationError(f"{location_id} latitude is outside -90..90.")
        if longitude is not None and not -180 <= longitude <= 180:
            raise ConfigurationError(f"{location_id} longitude is outside -180..180.")
        locations.append(
            Location(
                location_id=location_id,
                name=_require_str(item, "name"),
                latitude=latitude,
                longitude=longitude,
                coordinates_status=status,
                notes=_require_str(item, "notes"),
            )
        )
    return tuple(locations)


def _reject_embedded_secret(tomtom: dict[str, Any]) -> None:
    forbidden = {"api_key", "apikey", "apiKey", "key", "password"}
    found = forbidden.intersection(tomtom)
    if found:
        names = ", ".join(sorted(found))
        raise ConfigurationError(
            f"Do not store TomTom credentials in YAML (found: {names}). Use {TOMTOM_API_KEY_ENV}."
        )


def _mapping(document: dict[str, Any], key: str, path: Path) -> dict[str, Any]:
    value = document.get(key)
    if not isinstance(value, dict):
        raise ConfigurationError(f"{path.name} is missing the '{key}' mapping.")
    return value


def _require_str(document: dict[str, Any], key: str) -> str:
    value = document.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ConfigurationError(f"Configuration key '{key}' must be a non-empty string.")
    return value.strip()


def _require_int(document: dict[str, Any], key: str) -> int:
    value = document.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigurationError(f"Configuration key '{key}' must be an integer.")
    return value


def _require_bool(document: dict[str, Any], key: str) -> bool:
    value = document.get(key)
    if not isinstance(value, bool):
        raise ConfigurationError(f"Configuration key '{key}' must be a boolean.")
    return value


def _require_int_list(document: dict[str, Any], key: str) -> list[int]:
    value = document.get(key)
    if not isinstance(value, list) or not value:
        raise ConfigurationError(f"Configuration key '{key}' must be a non-empty list.")
    numbers: list[int] = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, int):
            raise ConfigurationError(f"Configuration key '{key}' must contain only integers.")
        numbers.append(item)
    return numbers


def _optional_float(document: dict[str, Any], key: str) -> float | None:
    value = document.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigurationError(f"Configuration key '{key}' must be a number or null.")
    return float(value)


def _optional_int(document: dict[str, Any], key: str) -> int | None:
    value = document.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigurationError(f"Configuration key '{key}' must be an integer or null.")
    return value


def _blank_to_none(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def _parse_bool(value: str | None, *, default: bool) -> bool:
    if value is None or not value.strip():
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes"}:
        return True
    if normalized in {"0", "false", "no"}:
        return False
    raise ConfigurationError(f"Expected a boolean environment value, got {value!r}.")
