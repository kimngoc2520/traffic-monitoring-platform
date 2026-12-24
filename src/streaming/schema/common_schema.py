"""Shared Bronze envelope schema for TomTom and Weather."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

METADATA_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), True),
        StructField("event_id", StringType(), True),
        StructField("dataset_id", StringType(), True),
        StructField("location_id", StringType(), True),
        StructField("mapping_version", StringType(), True),
        StructField("scheduled_ts", StringType(), True),
        StructField("event_ts", StringType(), True),
        StructField("fetched_ts", StringType(), True),
        StructField("source", StringType(), True),
        StructField("data_mode", StringType(), True),
        StructField("raw_uri", StringType(), True),
        StructField("content_type", StringType(), True),
        StructField("size_bytes", LongType(), True),
    ]
)

COORDINATE_SCHEMA = StructType(
    [
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
    ]
)

TOMTOM_CONTENT_SCHEMA = StructType(
    [
        StructField(
            "flowSegmentData",
            StructType(
                [
                    StructField("frc", StringType(), True),
                    StructField("currentSpeed", DoubleType(), True),
                    StructField("freeFlowSpeed", DoubleType(), True),
                    StructField("currentTravelTime", LongType(), True),
                    StructField("freeFlowTravelTime", LongType(), True),
                    StructField("confidence", DoubleType(), True),
                    StructField("roadClosure", BooleanType(), True),
                    StructField("@version", StringType(), True),
                    StructField(
                        "coordinates",
                        StructType(
                            [
                                StructField("coordinate", ArrayType(COORDINATE_SCHEMA), True),
                            ]
                        ),
                        True,
                    ),
                ]
            ),
            True,
        ),
    ]
)

WEATHER_CONTENT_SCHEMA = StructType(
    [
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("generationtime_ms", DoubleType(), True),
        StructField("utc_offset_seconds", IntegerType(), True),
        StructField("timezone", StringType(), True),
        StructField("timezone_abbreviation", StringType(), True),
        StructField("elevation", DoubleType(), True),
        StructField(
            "current_units",
            StructType(
                [
                    StructField("time", StringType(), True),
                    StructField("interval", StringType(), True),
                    StructField("temperature_2m", StringType(), True),
                    StructField("relative_humidity_2m", StringType(), True),
                    StructField("precipitation", StringType(), True),
                    StructField("rain", StringType(), True),
                    StructField("weather_code", StringType(), True),
                    StructField("wind_speed_10m", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "current",
            StructType(
                [
                    StructField("time", StringType(), True),
                    StructField("interval", IntegerType(), True),
                    StructField("temperature_2m", DoubleType(), True),
                    StructField("relative_humidity_2m", DoubleType(), True),
                    StructField("precipitation", DoubleType(), True),
                    StructField("rain", DoubleType(), True),
                    StructField("weather_code", IntegerType(), True),
                    StructField("wind_speed_10m", DoubleType(), True),
                ]
            ),
            True,
        ),
    ]
)
