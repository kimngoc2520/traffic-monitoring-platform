"""Observation keys: phase 2 team decision, shared across source and environment."""

EVENT_ID = "event_id"  # primary key, deduplication key and UTF-8 Kafka message key
JOIN_KEY_PARTS = ["data_mode", "dataset_id", "mapping_version", "location_id", "scheduled_ts"]
# Several cameras may watch one location, so camera rows are unique per camera.
SOURCE_KEY_PARTS = {"camera": [*JOIN_KEY_PARTS, "camera_id"]}


def with_join_key(df, name="join_key"):
    """Optional compatibility helper for downstream consumers; never a Silver column."""
    from pyspark.sql import functions as F

    return df.withColumn(name, F.concat_ws("|", *[F.col(c).cast("string") for c in JOIN_KEY_PARTS]))
