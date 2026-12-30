"""Bronze -> TomTom Silver."""

from pyspark.sql import functions as F

from src.streaming.common.quality import (
    common_rules,
    metadata_columns,
    parse_envelope,
    validate_and_dedup,
)
from src.streaming.schema.common_schema import TOMTOM_CONTENT_SCHEMA

# Contract (confirm with the team): these must be present or the row is quarantined.
# Everything else is nullable in the schema; problems there are counted as warnings.
# free_flow_speed NULL/0 is allowed on purpose: speed_ratio is then NULL (agreed rule).
REQUIRED = ["current_speed"]

WARNINGS = {
    "missing_free_flow_speed": "free_flow_speed IS NULL",
    "zero_free_flow_speed": "free_flow_speed = 0",
    "speed_ratio_above_one": "speed_ratio > 1",
    "speed_ratio_above_10": "speed_ratio > 10",
    "missing_travel_time": "current_travel_time IS NULL OR free_flow_travel_time IS NULL",
    "missing_confidence": "confidence IS NULL",
    "missing_coordinates": "coordinates IS NULL OR size(coordinates) = 0",
    "road_closed": "road_closure = true",
}

NAMES = {
    "frc": "frc",
    "currentSpeed": "current_speed",
    "freeFlowSpeed": "free_flow_speed",
    "currentTravelTime": "current_travel_time",
    "freeFlowTravelTime": "free_flow_travel_time",
    "confidence": "confidence",
    "roadClosure": "road_closure",
}


def transform_tomtom(raw, data_mode):
    c = F.col("_e.content.flowSegmentData")
    df = (
        parse_envelope(raw, TOMTOM_CONTENT_SCHEMA)
        .select(
            "raw_json",
            "_e",
            *metadata_columns(),
            F.col("_e.metadata.source").alias("_source"),
            *[
                c[k].cast("double").alias(v) if "travel" in v else c[k].alias(v)
                for k, v in NAMES.items()
            ],
            c["coordinates"]["coordinate"].alias("coordinates"),
        )
        .withColumn(
            "speed_ratio",
            F.when(F.col("free_flow_speed") > 0, F.col("current_speed") / F.col("free_flow_speed")),
        )
    )

    negative = ["current_speed", "free_flow_speed", "current_travel_time", "free_flow_travel_time"]
    rules = (
        common_rules("tomtom", data_mode)
        + [(f"MISSING_{n.upper()}", F.col(n).isNull()) for n in REQUIRED]
        + [(f"NEGATIVE_{n.upper()}", F.col(n) < 0) for n in negative]
        + [
            ("CONFIDENCE_OUT_OF_RANGE", (F.col("confidence") < 0) | (F.col("confidence") > 1)),
            (
                "INVALID_COORDINATE",
                F.expr(
                    "exists(coordinates, x -> x.latitude IS NULL OR x.longitude IS NULL "
                    "OR abs(x.latitude) > 90 OR abs(x.longitude) > 180)"
                ),
            ),
        ]
    )
    payload = [
        "dataset_id",
        "location_id",
        "mapping_version",
        "data_mode",
        "scheduled_ts",
        *NAMES.values(),
        "coordinates",
    ]
    return validate_and_dedup(df, rules, payload)
