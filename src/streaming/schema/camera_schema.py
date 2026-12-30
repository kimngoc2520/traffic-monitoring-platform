"""Camera Silver contract: metadata table (one row per image) and detections table."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

S, D, INT_TYPE, T = StringType(), DoubleType(), IntegerType(), TimestampType()


def _schema(columns):
    return StructType([StructField(n, t, nullable) for n, t, nullable in columns])


CAMERA_SILVER_SCHEMA = _schema(
    [
        ("observation_id", S, False),
        ("event_id", S, False),
        ("dataset_id", S, False),
        ("location_id", S, False),
        ("mapping_version", S, False),
        ("data_mode", S, False),
        ("camera_id", S, False),
        ("scheduled_ts", T, False),
        ("event_ts", T, True),
        ("fetched_ts", T, False),
        ("source", S, False),
        ("image_uri", S, False),
        ("stale_indicator", S, True),
        ("car_count", INT_TYPE, False),
        ("motorcycle_count", INT_TYPE, False),
        ("bus_count", INT_TYPE, False),
        ("truck_count", INT_TYPE, False),
        ("total_vehicles", INT_TYPE, False),
        ("avg_confidence", D, True),
        ("raw_uri", S, True),
        ("bronze_uri", S, False),
        ("processed_at", T, False),
        ("processing_run_id", S, False),
        ("schema_version", S, False),
    ]
)

DETECTION_SCHEMA = _schema(
    [
        ("detection_id", S, False),
        ("class_id", INT_TYPE, False),
        ("class_name", S, False),
        ("confidence", D, False),
        ("bbox_x1", D, False),
        ("bbox_y1", D, False),
        ("bbox_x2", D, False),
        ("bbox_y2", D, False),
    ]
)
