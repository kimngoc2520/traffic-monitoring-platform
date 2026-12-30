# test_project_config.py
from src.common.config import ConfigurationError, load_runtime_env, load_settings
from src.common.constants import DEFAULT_HOST_KAFKA_BOOTSTRAP_SERVERS


def _example_env(repo_root) -> dict[str, str]:
    values: dict[str, str] = {}
    text = (repo_root / ".env.example").read_text(encoding="utf-8")
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key] = value
    return values


def test_checked_in_configs_load(config_dir) -> None:
    settings = load_settings(config_dir, load_env_file=False)
    assert settings.polling_interval_seconds == 600
    assert [item.location_id for item in settings.locations] == [
        "loc-01",
        "loc-02",
        "loc-03",
        "loc-04",
    ]


def test_runtime_defaults_match_env_example(repo_root, monkeypatch) -> None:
    example = _example_env(repo_root)
    for name in (
        "KAFKA_BOOTSTRAP_SERVERS",
        "MINIO_ENDPOINT",
        "MINIO_ROOT_USER",
        "MINIO_ROOT_PASSWORD",
        "MINIO_SECURE",
        "ELASTICSEARCH_URL",
        "LOG_LEVEL",
        "CONFIG_DIR",
        "SPARK_CHECKPOINT_DIR",
        "R2_ENDPOINT_URL",
        "R2_ACCESS_KEY_ID",
        "R2_SECRET_ACCESS_KEY",
        "R2_BUCKET_NAME",
        "SAMPLE_RAW_BUCKET_NAME",
        "DATA_LAKE_BUCKET_NAME",
        "SAMPLE_DATA_LAKE_BUCKET_NAME",
        "DATASET_ENV",
    ):
        monkeypatch.delenv(name, raising=False)

    runtime = load_runtime_env(load_env_file=False)
    assert runtime.kafka_bootstrap_servers == example["KAFKA_BOOTSTRAP_SERVERS"]
    assert runtime.kafka_bootstrap_servers == DEFAULT_HOST_KAFKA_BOOTSTRAP_SERVERS
    assert "YOUR_TOMTOM_API_KEY" == example["TOMTOM_API_KEY"]
    assert "api.tomtom.com" not in example["TOMTOM_API_KEY"]


def test_env_example_values_are_visible_to_runtime(repo_root, monkeypatch) -> None:
    example = _example_env(repo_root)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", example["KAFKA_BOOTSTRAP_SERVERS"])
    monkeypatch.setenv("MINIO_ENDPOINT", example["MINIO_ENDPOINT"])
    monkeypatch.setenv("MINIO_ROOT_USER", example["MINIO_ROOT_USER"])
    monkeypatch.setenv("MINIO_ROOT_PASSWORD", example["MINIO_ROOT_PASSWORD"])
    monkeypatch.setenv("MINIO_SECURE", example["MINIO_SECURE"])
    monkeypatch.setenv("ELASTICSEARCH_URL", example["ELASTICSEARCH_URL"])
    monkeypatch.setenv("LOG_LEVEL", example["LOG_LEVEL"])
    monkeypatch.setenv("CONFIG_DIR", example["CONFIG_DIR"])

    runtime = load_runtime_env(load_env_file=False)
    assert runtime.minio_endpoint == example["MINIO_ENDPOINT"]
    assert runtime.minio_secure is False
    assert runtime.elasticsearch_url == "http://localhost:9200"
    assert runtime.log_level == "INFO"
    assert runtime.spark_checkpoint_dir is None


def test_sample_dataset_selects_sample_buckets(monkeypatch) -> None:
    monkeypatch.setenv("DATASET_ENV", "sample")
    monkeypatch.setenv("R2_BUCKET_NAME", "traffic-raw")
    monkeypatch.setenv("SAMPLE_RAW_BUCKET_NAME", "sample-raw")
    monkeypatch.setenv("DATA_LAKE_BUCKET_NAME", "real-traffic")
    monkeypatch.setenv("SAMPLE_DATA_LAKE_BUCKET_NAME", "sample-traffic")

    runtime = load_runtime_env(load_env_file=False)

    assert runtime.dataset_env == "sample"
    assert runtime.raw_bucket_name == "sample-raw"
    assert runtime.data_lake_bucket_name == "sample-traffic"


def test_real_dataset_selects_real_buckets(monkeypatch) -> None:
    monkeypatch.setenv("DATASET_ENV", "real")
    monkeypatch.setenv("R2_BUCKET_NAME", "traffic-raw")
    monkeypatch.setenv("SAMPLE_RAW_BUCKET_NAME", "sample-raw")
    monkeypatch.setenv("DATA_LAKE_BUCKET_NAME", "real-traffic")
    monkeypatch.setenv("SAMPLE_DATA_LAKE_BUCKET_NAME", "sample-traffic")

    runtime = load_runtime_env(load_env_file=False)

    assert runtime.dataset_env == "real"
    assert runtime.raw_bucket_name == "traffic-raw"
    assert runtime.data_lake_bucket_name == "real-traffic"


def test_invalid_dataset_env_is_rejected(monkeypatch) -> None:
    monkeypatch.setenv("DATASET_ENV", "testing")

    try:
        load_runtime_env(load_env_file=False)
    except ConfigurationError:
        pass
    else:
        raise AssertionError("Invalid DATASET_ENV should raise ConfigurationError.")
