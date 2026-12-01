"""Names and architecture invariants shared across the project.

Tunable values that operators change live in ``configs/``. The constants below
are fixed project decisions. ``load_settings`` checks the YAML files against them.
"""

SCHEDULED_TS = "scheduled_ts"
EVENT_TS = "event_ts"
FETCHED_TS = "fetched_ts"
INGEST_TS = "ingest_ts"
TIMESTAMP_FIELDS = (SCHEDULED_TS, EVENT_TS, FETCHED_TS, INGEST_TS)

BRONZE = "bronze"
SILVER = "silver"
GOLD = "gold"
MEDALLION_LAYERS = (BRONZE, SILVER, GOLD)

TRACK_A = "tomtom"
TRACK_B = "vision"

STORAGE_TIMEZONE = "UTC"
POLL_INTERVAL_SECONDS = 600
REQUIRED_LOCATION_COUNT = 4
PREDICTION_TARGET_FIELD = "speed_ratio"
PREDICTION_HORIZONS_MINUTES = (10, 20, 30)

TOMTOM_API_KEY_ENV = "TOMTOM_API_KEY"
LOG_LEVEL_ENV = "LOG_LEVEL"
CONFIG_DIR_ENV = "CONFIG_DIR"
KAFKA_BOOTSTRAP_SERVERS_ENV = "KAFKA_BOOTSTRAP_SERVERS"
MINIO_ENDPOINT_ENV = "MINIO_ENDPOINT"
MINIO_ACCESS_KEY_ENV = "MINIO_ROOT_USER"
MINIO_SECRET_KEY_ENV = "MINIO_ROOT_PASSWORD"
MINIO_SECURE_ENV = "MINIO_SECURE"
ES_URL_ENV = "ELASTICSEARCH_URL"
SPARK_CHECKPOINT_DIR_ENV = "SPARK_CHECKPOINT_DIR"

# Host-side default. Matches the HOST listener in docker-compose.yml.
# In-network clients must set KAFKA_BOOTSTRAP_SERVERS=kafka:9092.
DEFAULT_HOST_KAFKA_BOOTSTRAP_SERVERS = "localhost:29092"

PLACEHOLDER_API_KEYS = frozenset({"", "your_tomtom_api_key", "changeme"})
