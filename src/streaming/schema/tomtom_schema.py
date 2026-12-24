"""TomTom Silver contract, in the team's agreed column order."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.streaming.schema.common_schema import COORDINATE_SCHEMA

S, D, T = StringType(), DoubleType(), TimestampType()

TOMTOM_SILVER_SCHEMA = StructType(
    [
        StructField(n, t, nullable)
        for n, t, nullable in [
            ("event_id", S, False),
            ("dataset_id", S, False),
            ("location_id", S, False),
            ("mapping_version", S, False),
            ("data_mode", S, False),
            ("scheduled_ts", T, False),
            ("event_ts", T, True),
            ("fetched_ts", T, False),
            ("frc", S, True),
            ("current_speed", D, True),
            ("free_flow_speed", D, True),
            ("current_travel_time", D, True),
            ("free_flow_travel_time", D, True),
            ("confidence", D, True),
            ("road_closure", BooleanType(), True),
            ("coordinates", ArrayType(COORDINATE_SCHEMA), True),
            ("speed_ratio", D, True),
            ("raw_uri", S, False),
            ("bronze_uri", S, False),
            ("processed_at", T, False),
            ("processing_run_id", S, False),
            ("schema_version", S, False),
        ]
    ]
)
