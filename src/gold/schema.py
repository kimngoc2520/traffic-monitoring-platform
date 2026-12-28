"""Gold traffic_base v1 logical schema; physical Parquet fields may be nullable."""

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

SCHEMA_VERSION = "1.0"
_FIELDS = [
    ("data_mode", StringType(), False),
    ("dataset_id", StringType(), False),
    ("mapping_version", StringType(), False),
    ("location_id", StringType(), False),
    ("processing_run_id", StringType(), False),
    ("schema_version", StringType(), False),
    ("time_slot", TimestampType(), False),
    ("processed_at", TimestampType(), False),
    ("local_ts", TimestampNTZType(), False),
    ("local_date", DateType(), False),
    ("tomtom_missing", BooleanType(), False),
    ("weather_missing", BooleanType(), False),
    ("camera_missing", BooleanType(), False),
]
_FIELDS += [
    (name, StringType(), True)
    for name in [
        "camera_id",
        "frc",
        "stale_indicator",
        "image_uri",
        "tomtom_event_id",
        "weather_event_id",
        "camera_event_id",
    ]
]
_FIELDS += [(name, TimestampType(), True) for name in ["scheduled_ts", "current_time"]]
_FIELDS += [
    (name, DoubleType(), True)
    for name in [
        "current_speed",
        "free_flow_speed",
        "current_travel_time",
        "free_flow_travel_time",
        "traffic_confidence",
        "speed_ratio",
        "speed_difference",
        "travel_time_ratio",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "rain",
        "wind_speed_10m",
        "weather_observation_age_seconds",
        "avg_confidence",
    ]
]
_FIELDS += [
    (name, IntegerType(), True)
    for name in [
        "current_interval",
        "weather_code",
        "car_count",
        "motorcycle_count",
        "bus_count",
        "truck_count",
        "total_vehicles",
    ]
]
_FIELDS += [
    (name, BooleanType(), True) for name in ["road_closure", "is_raining", "is_construction"]
]
TRAFFIC_BASE_SCHEMA = StructType([StructField(*field) for field in _FIELDS])
PRIMARY_KEY = ["data_mode", "dataset_id", "mapping_version", "location_id", "time_slot"]
