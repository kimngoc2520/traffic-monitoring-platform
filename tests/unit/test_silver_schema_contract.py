from src.streaming.schema.tomtom_schema import TOMTOM_SILVER_SCHEMA
from src.streaming.schema.weather_schema import WEATHER_SILVER_SCHEMA

TOMTOM = [
    "event_id",
    "dataset_id",
    "location_id",
    "mapping_version",
    "data_mode",
    "scheduled_ts",
    "event_ts",
    "fetched_ts",
    "frc",
    "current_speed",
    "free_flow_speed",
    "current_travel_time",
    "free_flow_travel_time",
    "confidence",
    "road_closure",
    "coordinates",
    "speed_ratio",
    "raw_uri",
    "bronze_uri",
    "processed_at",
    "processing_run_id",
    "schema_version",
]

# The 48 agreed Weather columns, in the agreed order (section 3 of the design note).
WEATHER_48 = [
    "schema_version",
    "event_id",
    "dataset_id",
    "location_id",
    "mapping_version",
    "scheduled_ts",
    "event_ts",
    "fetched_ts",
    "source",
    "data_mode",
    "raw_uri",
    "content_type",
    "size_bytes",
    "latitude",
    "longitude",
    "generationtime_ms",
    "utc_offset_seconds",
    "timezone",
    "timezone_abbreviation",
    "elevation",
    "time_unit",
    "interval_unit",
    "temperature_2m_unit",
    "relative_humidity_2m_unit",
    "precipitation_unit",
    "rain_unit",
    "weather_code_unit",
    "wind_speed_10m_unit",
    "current_time",
    "current_interval",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "rain",
    "weather_code",
    "wind_speed_10m",
    "hour_of_day",
    "day_of_week",
    "is_weekend",
    "hour_sin",
    "hour_cos",
    "weather_condition",
    "is_raining",
    "has_precipitation",
    "temperature_humidity_interaction",
    "rain_wind_interaction",
    "precipitation_wind_interaction",
    "weather_observation_age_seconds",
]
WEATHER_EXTRA = ["bronze_uri", "processed_at", "processing_run_id", "bronze_schema_version"]

TYPES = {
    "event_id": "string",
    "scheduled_ts": "timestamp",
    "current_speed": "double",
    "coordinates": "array",
    "speed_ratio": "double",
    "processed_at": "timestamp",
}


def test_tomtom_exact_names_and_order():
    assert [f.name for f in TOMTOM_SILVER_SCHEMA.fields] == TOMTOM


def test_tomtom_types_and_nullability():
    f = {x.name: x for x in TOMTOM_SILVER_SCHEMA.fields}
    for name, t in TYPES.items():
        assert f[name].dataType.simpleString().startswith(t)
    assert not f["event_id"].nullable and f["event_ts"].nullable and f["current_speed"].nullable


def test_weather_exact_names_and_order():
    names = [f.name for f in WEATHER_SILVER_SCHEMA.fields]
    assert names[:48] == WEATHER_48 and names[48:] == WEATHER_EXTRA and len(names) == 52


def test_weather_types():
    f = {x.name: x.dataType.simpleString() for x in WEATHER_SILVER_SCHEMA.fields}
    assert f["current_time"] == "timestamp" and f["weather_code"] == "int"
    assert f["is_weekend"] == "boolean" and f["size_bytes"] == "bigint"
    assert f["hour_sin"] == "double" and f["utc_offset_seconds"] == "int"
