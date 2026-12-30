"""Silver to Gold traffic_base batch processing and create-only publication."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import uuid
from datetime import UTC, date, datetime, time, timedelta
from functools import reduce
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

from src.streaming.common.keys import EVENT_ID, JOIN_KEY_PARTS, SOURCE_KEY_PARTS
from src.streaming.schema.camera_schema import CAMERA_SILVER_SCHEMA
from src.streaming.schema.tomtom_schema import TOMTOM_SILVER_SCHEMA
from src.streaming.schema.weather_schema import WEATHER_SILVER_SCHEMA

JOIN_KEYS = tuple(JOIN_KEY_PARTS)
SILVER_SCHEMA_VERSION = "1.0"
SOURCE_PATHS = {
    "tomtom": "silver/tomtom",
    "weather": "silver/weather",
    "camera": "silver/camera/metadata",
}
SCHEMAS = {
    "tomtom": TOMTOM_SILVER_SCHEMA,
    "weather": WEATHER_SILVER_SCHEMA,
    "camera": CAMERA_SILVER_SCHEMA,
}
LEGACY_GOLD_PREFIX = "gold/traffic_base"
DEFAULT_GOLD_OUTPUT_PREFIX = "gold/traffic_base_v2"
SLOT_MINUTES = 10
GOLD_TIMEZONE = "Asia/Ho_Chi_Minh"
GOLD_TRANSFORM_VERSION = "camera-integration-v1"
logger = logging.getLogger(__name__)


def utc_window(day: date, timezone: str) -> tuple[datetime, datetime]:
    """Chuyển khoảng ngày Việt Nam thành khoảng UTC"""
    zone = ZoneInfo(timezone)
    start = datetime.combine(day, time.min, zone).astimezone(UTC)
    end = datetime.combine(day + timedelta(days=1), time.min, zone).astimezone(UTC)
    return start, end


def utc_partition_dates(start: datetime, end: datetime) -> list[date]:
    """Xác định các partition Silver UTC cần đọc"""
    if start.utcoffset() is None or end.utcoffset() is None or start >= end:
        raise ValueError("Expected an increasing interval with timezone-aware datetimes")
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    current, last = start.date(), (end - timedelta(microseconds=1)).date()
    result = []
    while current <= last:
        result.append(current)
        current += timedelta(days=1)
    return result


def collection_window(mode, start=None, end=None):
    """Return configured UTC collection bounds, end exclusive, on 10-minute slots."""
    import os

    if bool(start) != bool(end):
        raise ValueError("Specify both collection bounds together")
    if not start:
        start = os.getenv("GOLD_COLLECTION_START_UTC")
        end = os.getenv("GOLD_COLLECTION_END_UTC")
    if mode == "sample" and not start and not end:
        start, end = "2026-12-13T00:00:00Z", "2026-12-23T00:00:00Z"
    if mode not in {"sample", "real"} or not start or not end:
        raise ValueError("Configure both GOLD_COLLECTION_START_UTC and GOLD_COLLECTION_END_UTC")

    def parse(value):
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if result.utcoffset() is None:
            raise ValueError("Collection bounds require explicit UTC offsets")
        result = result.astimezone(UTC)
        if result.second or result.microsecond or result.minute % 10:
            raise ValueError("Collection bounds must align to 10-minute slots")
        return result

    start, end = parse(start), parse(end)
    if start >= end:
        raise ValueError("Collection end must follow start (exclusive)")
    return start, end


def collection_intersection(day, collection):
    start, end = utc_window(day, "Asia/Ho_Chi_Minh")
    begin, finish = max(start, collection[0]), min(end, collection[1])
    if begin >= finish:
        raise ValueError(f"No collection window intersects {day}")
    return begin, finish


def discover_partition(sink, source: str, day: date) -> dict:
    """Kiểm tra _SUCCESS.json, danh sách Parquet, ETag và kích thước"""
    if source not in SCHEMAS:
        raise ValueError(f"Unsupported source: {source}")
    prefix = f"{SOURCE_PATHS[source]}/date={day.isoformat()}"
    marker_key = f"{prefix}/_SUCCESS.json"
    marker_head = sink.head(marker_key)
    marker = sink.read_json(marker_key) if marker_head else None
    if (
        not isinstance(marker, dict)
        or marker.get("source") != source
        or marker.get("date") != str(day)
    ):
        raise ValueError(f"Missing or invalid published marker: {marker_key}")
    files = sink.inventory(prefix)
    if not files or any(not f["key"].endswith(".snappy.parquet") for f in files):
        raise ValueError(f"Missing or invalid Silver Parquet inventory: {prefix}")
    if type(marker.get("records")) is not int or marker["records"] <= 0:
        raise ValueError(f"Invalid record count in {marker_key}")
    if type(marker.get("bytes")) is not int or marker["bytes"] != sum(f["bytes"] for f in files):
        raise ValueError(f"Silver marker byte count differs from inventory: {prefix}")
    if (
        marker.get("schema_version") != SILVER_SCHEMA_VERSION
        or not marker.get("processing_run_id")
        or type(marker.get("batches")) is not int
        or marker["batches"] <= 0
        or type(marker.get("images")) is not int
        or marker["images"] != (marker["records"] if source == "camera" else 0)
    ):
        raise ValueError(f"Invalid Silver marker lineage or counts: {marker_key}")
    try:
        published_at = datetime.fromisoformat(marker["publishedAt"].replace("Z", "+00:00"))
        if published_at.utcoffset() != timedelta(0):
            raise ValueError("publication time must be UTC")
    except (KeyError, ValueError, TypeError, AttributeError) as exc:
        raise ValueError(f"Invalid Silver marker publication timestamp: {marker_key}") from exc
    # Request metadata (such as request IDs) differs even for the same object.
    # Compare only stable object identity fields and fail closed if it disappeared.
    latest_head = sink.head(marker_key)
    identity_fields = ("ETag", "ContentLength", "VersionId")
    if not latest_head or any(
        marker_head.get(field) != latest_head.get(field) for field in identity_fields
    ):
        raise RuntimeError(f"Silver marker changed during discovery: {marker_key}")
    sink.verify_inventory(files)
    identity = {
        "source": source,
        "date": str(day),
        "marker": marker,
        "marker_etag": marker_head["ETag"],
        "files": files,
    }
    fingerprint = hashlib.sha256(
        json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    return {**identity, "fingerprint": fingerprint}


def read_partition(spark, sink, inventory: dict):
    """Read only inventoried files via S3A and validate the Silver contract and count."""
    sink.verify_inventory(inventory["files"])
    frame = spark.read.parquet(*[sink.path(item["key"]) for item in inventory["files"]])
    validate_silver(frame, inventory["source"])
    if frame.count() != inventory["marker"]["records"]:
        raise ValueError("Silver marker record count differs from Parquet")
    invalid = (
        (F.to_date("scheduled_ts") != F.lit(inventory["date"]).cast("date"))
        | (F.col("processing_run_id") != inventory["marker"]["processing_run_id"])
        | (F.col("schema_version") != inventory["marker"]["schema_version"])
    )
    if frame.filter(invalid).limit(1).count():
        raise ValueError("Silver partition date or processing lineage differs from marker")
    sink.verify_inventory(inventory["files"])
    return frame


def validate_silver(frame, source: str) -> None:
    """Kiểm tra schema, kiểu dữ liệu và trường bắt buộc"""
    if source not in SCHEMAS:
        raise ValueError(f"Unsupported source: {source}")
    schema = SCHEMAS[source]
    if frame.columns != schema.fieldNames() or [f.dataType for f in frame.schema] != [
        f.dataType for f in schema
    ]:
        raise ValueError(f"{source} Silver schema or types differ from contract")
    required = {f.name for f in schema if not f.nullable} | {
        "bronze_uri",
        "processed_at",
        "processing_run_id",
    }
    missing = reduce(lambda a, b: a | b, (F.col(c).isNull() for c in required), F.lit(False))
    blank_keys = reduce(
        lambda a, b: a | b,
        (F.trim(F.col(c)) == "" for c in JOIN_KEYS if c != "scheduled_ts"),
        F.lit(False),
    )
    if frame.filter(missing | blank_keys).limit(1).count():
        raise ValueError(f"{source} Silver contains null required values or blank keys")
    if (
        "event_id" not in frame.columns
        or frame.filter(F.col("event_id").isNull() | (F.trim("event_id") == "")).limit(1).count()
    ):
        raise ValueError(f"{source} Silver contains a null or blank event_id")
    if source == "camera":
        counts = ["car_count", "motorcycle_count", "bus_count", "truck_count"]
        invalid = F.lit(False)
        for name in counts:
            invalid = invalid | F.col(name).isNull() | (F.col(name) < 0)
        invalid = invalid | (F.col("total_vehicles") < 0)
        invalid = invalid | (F.col("total_vehicles") != sum(F.col(name) for name in counts))
        confidence = F.col("avg_confidence")
        invalid = invalid | (
            confidence.isNotNull()
            & (
                (confidence < 0)
                | (confidence > 1)
                | F.isnan(confidence)
                | (F.abs(confidence) == float("inf"))
            )
        )
        invalid = (
            invalid
            | ((F.col("total_vehicles") == 0) & confidence.isNotNull())
            | ((F.col("total_vehicles") > 0) & confidence.isNull())
        )
        invalid = invalid | (F.col("source") != F.lit("camera"))
        invalid = invalid | (F.trim(F.col("camera_id")) == "")
        invalid = invalid | ~(
            F.col("image_uri").startswith("r2://") & F.col("image_uri").contains("/bronze/")
        )
        invalid = invalid | (F.col("observation_id") != F.col("event_id"))
        if frame.filter(invalid).limit(1).count():
            raise ValueError("camera Silver violates vehicle count, confidence, or source contract")


def validate_keys(frame, source: str) -> None:
    """Reject duplicate keys even if all non-key fields happen to be identical."""
    null_key = reduce(lambda a, b: a | b, (F.col(c).isNull() for c in JOIN_KEYS), F.lit(False))
    if frame.filter(null_key).limit(1).count():
        raise ValueError(f"{source}: null composite key")
    if frame.groupBy(*JOIN_KEYS).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{source}: duplicate or conflicting composite keys")
    if frame.groupBy(EVENT_ID).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{source}: duplicate event_id")
    if (
        source == "camera"
        and frame.groupBy(*SOURCE_KEY_PARTS["camera"])
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    ):
        raise ValueError("camera: duplicate source key")


def configured_camera_mapping(data_mode=None, dataset_id=None, mapping_version=None):
    """Return Camera IDs from the mapping selected by complete source identity."""
    from src.common.location_mapping import resolve_mapping, resolve_mapping_for_mode

    if data_mode is None and dataset_id is None and mapping_version is None:
        mapping = resolve_mapping_for_mode("sample")
    elif data_mode is not None and dataset_id is None and mapping_version is None:
        mapping = resolve_mapping_for_mode(data_mode)
    elif data_mode is not None and dataset_id is not None and mapping_version is not None:
        mapping = resolve_mapping(data_mode, dataset_id, mapping_version)
    else:
        raise ValueError("Supply all mapping identity fields or none")
    return mapping["camera_mapping"]

def validate_camera_mapping(camera, mapping=None):
    """Reject Camera rows outside the Camera mapping for their full Silver identity."""
    from src.common.location_mapping import resolve_mapping_from_frames

    if mapping is None:
        mapping = resolve_mapping_from_frames([camera])["camera_mapping"]
    elif "camera_mapping" in mapping:
        mapping = mapping["camera_mapping"]
    configured = [(location, camera_id) for location, camera_id in mapping.items() if camera_id]
    if len(configured) != len(mapping) or len({camera_id for _, camera_id in configured}) != len(
        configured
    ):
        raise ValueError("Camera mapping must configure one distinct camera per location")
    pairs = F.array(
        *[
            F.struct(F.lit(location).alias("location_id"), F.lit(camera_id).alias("camera_id"))
            for location, camera_id in configured
        ]
    )
    mapped = F.exists(
        pairs,
        lambda item: (
            (item["location_id"] == F.col("location_id"))
            & (item["camera_id"] == F.col("camera_id"))
        ),
    )
    if camera.filter(~mapped).limit(1).count():
        raise ValueError("camera Silver contains a row outside configured camera mapping")
    return camera

def join_sources(tomtom, weather, camera=None, camera_mapping=None):
    """Exact FULL JOIN; retain each source as a struct to preserve lineage."""
    validate_keys(tomtom, "tomtom")
    validate_keys(weather, "weather")
    if camera is not None:
        validate_keys(camera, "camera")
        validate_camera_mapping(camera, camera_mapping)
    left = tomtom.select(*JOIN_KEYS, F.struct(*[F.col(c) for c in tomtom.columns]).alias("tomtom"))
    right = weather.select(
        *JOIN_KEYS, F.struct(*[F.col(c) for c in weather.columns]).alias("weather")
    )
    joined = left.join(right, list(JOIN_KEYS), "full")
    if camera is None:
        return joined
    camera_side = camera.select(
        *JOIN_KEYS, F.struct(*[F.col(c) for c in camera.columns]).alias("camera")
    )
    return joined.join(camera_side, list(JOIN_KEYS), "full")


def configured_locations(data_mode=None, dataset_id=None, mapping_version=None):
    """Return location IDs from the mapping selected by complete source identity."""
    from src.common.location_mapping import resolve_mapping, resolve_mapping_for_mode

    if data_mode is None and dataset_id is None and mapping_version is None:
        mapping = resolve_mapping_for_mode("sample")
    elif data_mode is not None and dataset_id is None and mapping_version is None:
        mapping = resolve_mapping_for_mode(data_mode)
    elif data_mode is not None and dataset_id is not None and mapping_version is not None:
        mapping = resolve_mapping(data_mode, dataset_id, mapping_version)
    else:
        raise ValueError("Supply all mapping identity fields or none")
    return mapping["mapping_version"], mapping["location_ids"]

def build_grid(joined, day, mapping=None, collection=None):
    """Grid all four locations from the mapping resolved for the joined identity."""
    if mapping is None:
        from src.common.location_mapping import resolve_mapping_from_frames

        mapping = resolve_mapping_from_frames([joined])
    if isinstance(mapping, dict):
        version, locations = mapping["mapping_version"], mapping["location_ids"]
        context_invalid = (
            (F.col("data_mode") != F.lit(mapping["data_mode"]))
            | (F.col("dataset_id") != F.lit(mapping["dataset_id"]))
            | (F.col("mapping_version") != F.lit(mapping["mapping_version"]))
        )
    else:
        version, locations = mapping
        context_invalid = F.col("mapping_version") != F.lit(version)
    start, end = utc_window(day, "Asia/Ho_Chi_Minh")
    filtered = joined.filter(
        (F.col("scheduled_ts") >= F.lit(start)) & (F.col("scheduled_ts") < F.lit(end))
    )
    slotted = filtered.withColumn(
        "time_slot", (F.floor(F.col("scheduled_ts").cast("long") / 600) * 600).cast("timestamp")
    )
    key = [*JOIN_KEYS[:-1], "time_slot"]
    if slotted.groupBy(*key).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Multiple exact observations fall in the same Gold time slot")
    if slotted.filter(context_invalid | ~F.col("location_id").isin(locations)).limit(1).count():
        raise ValueError(
            "Silver identity, location or mapping_version does not match resolved configuration"
        )
    identities = slotted.select("data_mode", "dataset_id", "mapping_version").distinct()
    if identities.count() != 1:
        raise ValueError("A Gold day must contain exactly one resolved data identity")
    if collection and identities.select("data_mode", "dataset_id").distinct().limit(2).count() > 1:
        raise ValueError("Collection bounds must apply to exactly one dataset identity per run")
    locations_df = joined.sparkSession.createDataFrame(
        [(loc,) for loc in locations], "location_id string"
    )
    identities = identities.crossJoin(locations_df)
    slots = joined.sparkSession.range(144).select(
        (F.lit(int(start.timestamp())) + F.col("id") * 600).cast("timestamp").alias("time_slot")
    )
    return identities.crossJoin(slots).join(slotted, key, "left")

def transform(grid, run_id, processed_at):
    from src.gold.schema import SCHEMA_VERSION, TRAFFIC_BASE_SCHEMA

    c = F.col
    has_camera = "camera" in grid.columns

    def camera_value(name):
        return c(f"camera.{name}") if has_camera else F.lit(None)

    values = {
        name: c(name)
        for name in (
            "data_mode",
            "dataset_id",
            "mapping_version",
            "location_id",
            "time_slot",
            "scheduled_ts",
        )
    }
    values.update(
        {
            "processing_run_id": F.lit(run_id),
            "schema_version": F.lit(SCHEMA_VERSION),
            "processed_at": F.lit(processed_at),
            "local_ts": F.from_utc_timestamp(c("time_slot"), "Asia/Ho_Chi_Minh").cast(
                "timestamp_ntz"
            ),
            "local_date": F.to_date(F.from_utc_timestamp(c("time_slot"), "Asia/Ho_Chi_Minh")),
            "tomtom_missing": c("tomtom").isNull(),
            "weather_missing": c("weather").isNull(),
            "camera_missing": c("camera").isNull() if has_camera else F.lit(True),
            "tomtom_event_id": c("tomtom.event_id"),
            "weather_event_id": c("weather.event_id"),
            "camera_event_id": camera_value("event_id"),
            "camera_id": camera_value("camera_id"),
            "image_uri": camera_value("image_uri"),
            "stale_indicator": camera_value("stale_indicator"),
            "avg_confidence": camera_value("avg_confidence"),
            "car_count": camera_value("car_count"),
            "motorcycle_count": camera_value("motorcycle_count"),
            "bus_count": camera_value("bus_count"),
            "truck_count": camera_value("truck_count"),
            "total_vehicles": camera_value("total_vehicles"),
            "traffic_confidence": c("tomtom.confidence"),
            "speed_difference": c("tomtom.free_flow_speed") - c("tomtom.current_speed"),
            "travel_time_ratio": F.when(
                c("tomtom.free_flow_travel_time") > 0,
                c("tomtom.current_travel_time") / c("tomtom.free_flow_travel_time"),
            ),
            "weather_observation_age_seconds": c("weather.fetched_ts").cast("double")
            - c("weather.current_time").cast("double"),
        }
    )
    for name in [
        "frc",
        "current_speed",
        "free_flow_speed",
        "current_travel_time",
        "free_flow_travel_time",
        "speed_ratio",
        "road_closure",
    ]:
        values[name] = c(f"tomtom.{name}")
    for name in [
        "current_time",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "rain",
        "wind_speed_10m",
        "current_interval",
        "weather_code",
        "is_raining",
    ]:
        values[name] = c(f"weather.{name}")
    return grid.select(
        *[
            values.get(f.name, F.lit(None)).cast(f.dataType).alias(f.name)
            for f in TRAFFIC_BASE_SCHEMA
        ]
    )


def validate_gold(frame, day):
    from src.gold.schema import PRIMARY_KEY, TRAFFIC_BASE_SCHEMA

    if frame.columns != TRAFFIC_BASE_SCHEMA.fieldNames() or [f.dataType for f in frame.schema] != [
        f.dataType for f in TRAFFIC_BASE_SCHEMA
    ]:
        raise ValueError("Gold schema/type mismatch")
    missing = reduce(
        lambda a, b: a | b,
        (F.col(f.name).isNull() for f in TRAFFIC_BASE_SCHEMA if not f.nullable),
        F.lit(False),
    )
    if frame.filter(missing | (F.col("local_date") != F.lit(day))).limit(1).count():
        raise ValueError("Gold required fields or local_date invalid")
    if frame.groupBy(*PRIMARY_KEY).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Duplicate Gold primary key")
    present = ~F.col("camera_missing")
    count_columns = ["car_count", "motorcycle_count", "bus_count", "truck_count"]
    invalid_camera = (
        (F.col("camera_missing") != F.col("camera_event_id").isNull())
        | (
            F.col("camera_missing")
            & reduce(
                lambda a, b: a | b,
                (
                    F.col(name).isNotNull()
                    for name in [
                        "camera_id",
                        "camera_event_id",
                        "image_uri",
                        "stale_indicator",
                        "avg_confidence",
                        *count_columns,
                        "total_vehicles",
                    ]
                ),
                F.lit(False),
            )
        )
        | (
            present
            & (
                F.col("camera_id").isNull()
                | F.col("image_uri").isNull()
                | reduce(
                    lambda a, b: a | b,
                    (F.col(name).isNull() | (F.col(name) < 0) for name in count_columns),
                    F.lit(False),
                )
                | F.col("total_vehicles").isNull()
                | (F.col("total_vehicles") < 0)
                | (F.col("total_vehicles") != sum(F.col(name) for name in count_columns))
                | (
                    F.col("avg_confidence").isNotNull()
                    & (
                        (F.col("avg_confidence") < 0)
                        | (F.col("avg_confidence") > 1)
                        | F.isnan("avg_confidence")
                        | (F.abs(F.col("avg_confidence")) == float("inf"))
                    )
                )
                | ((F.col("total_vehicles") == 0) & F.col("avg_confidence").isNotNull())
                | ((F.col("total_vehicles") > 0) & F.col("avg_confidence").isNull())
            )
        )
    )
    if frame.filter(invalid_camera).limit(1).count():
        raise ValueError("Gold Camera missing flag, lineage, or vehicle values are inconsistent")
    identity_counts = frame.groupBy(
        "data_mode", "dataset_id", "mapping_version", "location_id"
    ).count()
    if identity_counts.filter(F.col("count") != 144).limit(1).count():
        raise ValueError("Gold grid does not have 144 slots per identity and location")
    invalid_slot = (F.minute("time_slot") % 10 != 0) | (F.second("time_slot") != 0)
    if frame.filter(invalid_slot).limit(1).count():
        raise ValueError("Gold time_slot is not floored to a UTC 10-minute boundary")
    return frame.count()


def quality_report(frame, day, inputs, day_input_counts=None, collection=None, joined_count=None):
    from src.gold.schema import PRIMARY_KEY

    count = validate_gold(frame, day)
    numeric = [
        "current_speed",
        "free_flow_speed",
        "current_travel_time",
        "free_flow_travel_time",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "rain",
        "wind_speed_10m",
        "weather_observation_age_seconds",
        "speed_ratio",
        "speed_difference",
        "travel_time_ratio",
        "avg_confidence",
    ]
    invalid = (
        frame.agg(
            *[
                F.sum(
                    F.when(
                        F.isnan(F.col(name)) | (F.abs(F.col(name)) == float("inf")), 1
                    ).otherwise(0)
                ).alias(name)
                for name in numeric
            ]
        )
        .first()
        .asDict()
    )
    metrics = (
        frame.agg(
            F.sum(F.when(~F.col("tomtom_missing"), 1).otherwise(0)).alias("tomtom_records"),
            F.sum(F.when(~F.col("weather_missing"), 1).otherwise(0)).alias("weather_records"),
            F.sum(
                F.when(~F.col("tomtom_missing") & ~F.col("weather_missing"), 1).otherwise(0)
            ).alias("matched"),
            F.sum(F.when(F.col("tomtom_missing") & F.col("weather_missing"), 1).otherwise(0)).alias(
                "missing_both"
            ),
            F.sum(F.when(~F.col("camera_missing"), 1).otherwise(0)).alias("camera_records"),
            F.sum(
                F.when(
                    ~F.col("tomtom_missing") & ~F.col("weather_missing") & ~F.col("camera_missing"),
                    1,
                ).otherwise(0)
            ).alias("matched_all_three"),
            F.sum(
                F.when(
                    (
                        (~F.col("tomtom_missing")).cast("int")
                        + (~F.col("weather_missing")).cast("int")
                        + (~F.col("camera_missing")).cast("int")
                    )
                    == 1,
                    1,
                ).otherwise(0)
            ).alias("slots_with_exactly_one_source"),
            F.sum(
                F.when(
                    (
                        (~F.col("tomtom_missing")).cast("int")
                        + (~F.col("weather_missing")).cast("int")
                        + (~F.col("camera_missing")).cast("int")
                    )
                    == 2,
                    1,
                ).otherwise(0)
            ).alias("slots_with_exactly_two_sources"),
            F.sum(
                F.when(
                    F.col("tomtom_missing") & F.col("weather_missing") & F.col("camera_missing"), 1
                ).otherwise(0)
            ).alias("slots_missing_all_sources"),
            F.sum(
                F.when(
                    ~F.col("tomtom_missing") | ~F.col("weather_missing") | ~F.col("camera_missing"),
                    1,
                ).otherwise(0)
            ).alias("slots_with_at_least_one_source"),
        )
        .first()
        .asDict()
    )
    if day_input_counts and any(
        metrics[f"{source}_records"] != day_input_counts[source]
        for source in SCHEMAS
        if source in day_input_counts
    ):
        raise ValueError("Source cardinality changed during FULL JOIN or grid construction")
    nonnegative = [
        "current_speed",
        "free_flow_speed",
        "current_travel_time",
        "free_flow_travel_time",
        "precipitation",
        "rain",
        "wind_speed_10m",
        "weather_observation_age_seconds",
    ]
    negative = (
        frame.agg(
            *[F.sum(F.when(F.col(name) < 0, 1).otherwise(0)).alias(name) for name in nonnegative]
        )
        .first()
        .asDict()
    )
    if collection:
        window_start, window_end = collection_intersection(day, collection)
        expected_per_location = int((window_end - window_start).total_seconds() // 600)
        within = (F.col("time_slot") >= F.lit(window_start)) & (
            F.col("time_slot") < F.lit(window_end)
        )
    else:
        expected_per_location, within = 144, F.lit(True)
    coverage = (
        frame.groupBy("data_mode", "dataset_id", "mapping_version", "location_id")
        .agg(
            F.count("*").alias("slots"),
            F.sum(F.when(within & ~F.col("tomtom_missing"), 1).otherwise(0)).alias(
                "observed_tomtom"
            ),
            F.sum(F.when(within & ~F.col("weather_missing"), 1).otherwise(0)).alias(
                "observed_weather"
            ),
            F.sum(
                F.when(within & ~(F.col("tomtom_missing") & F.col("weather_missing")), 1).otherwise(
                    0
                )
            ).alias("observed_slots"),
            F.sum(F.when(within & ~F.col("camera_missing"), 1).otherwise(0)).alias(
                "observed_camera"
            ),
            F.sum(
                F.when(
                    within
                    & ~F.col("tomtom_missing")
                    & ~F.col("weather_missing")
                    & ~F.col("camera_missing"),
                    1,
                ).otherwise(0)
            ).alias("matched_all_three"),
            F.sum(
                F.when(
                    within
                    & (
                        ~F.col("tomtom_missing")
                        | ~F.col("weather_missing")
                        | ~F.col("camera_missing")
                    ),
                    1,
                ).otherwise(0)
            ).alias("observed_any_source"),
            F.sum(F.col("tomtom_missing").cast("int")).alias("missing_tomtom"),
            F.sum(F.col("weather_missing").cast("int")).alias("missing_weather"),
            F.sum(F.col("camera_missing").cast("int")).alias("missing_camera"),
            F.sum((F.col("tomtom_missing") & F.col("weather_missing")).cast("int")).alias(
                "missing_both"
            ),
            F.sum(F.when(~within & ~F.col("tomtom_missing"), 1).otherwise(0)).alias(
                "tomtom_outside_collection"
            ),
            F.sum(F.when(~within & ~F.col("weather_missing"), 1).otherwise(0)).alias(
                "weather_outside_collection"
            ),
            F.sum(F.when(~within & ~F.col("camera_missing"), 1).otherwise(0)).alias(
                "camera_outside_collection"
            ),
        )
        .orderBy("dataset_id", "mapping_version", "location_id")
        .collect()
    )
    for row in coverage:
        if row.slots != 144:
            raise ValueError("Grid does not have 144 slots per observed identity/location")
    camera_counts = ["car_count", "motorcycle_count", "bus_count", "truck_count"]
    negative_camera_count = reduce(
        lambda a, b: a | b,
        (F.col(name) < 0 for name in camera_counts),
        F.lit(False),
    )
    invalid_camera_confidence = F.col("avg_confidence").isNotNull() & (
        (F.col("avg_confidence") < 0)
        | (F.col("avg_confidence") > 1)
        | F.isnan("avg_confidence")
        | (F.abs(F.col("avg_confidence")) == float("inf"))
    )
    camera_missing_fields = reduce(
        lambda a, b: a | b,
        (
            F.col(name).isNotNull()
            for name in [
                "camera_id",
                "camera_event_id",
                "image_uri",
                "stale_indicator",
                "avg_confidence",
                *camera_counts,
                "total_vehicles",
            ]
        ),
        F.lit(False),
    )
    camera_metrics = (
        frame.agg(
            F.sum(
                F.when(~F.col("camera_missing") & (F.col("total_vehicles") == 0), 1).otherwise(0)
            ).alias("zero_vehicle_images"),
            F.sum(F.col("camera_missing").cast("int")).alias("camera_missing_slots"),
            F.sum(
                F.when(~F.col("camera_missing") & F.col("avg_confidence").isNull(), 1).otherwise(0)
            ).alias("camera_null_avg_confidence"),
            F.sum(
                F.when(
                    ~F.col("camera_missing")
                    & reduce(
                        lambda a, b: a | b, (F.col(n).isNull() for n in camera_counts), F.lit(False)
                    ),
                    1,
                ).otherwise(0)
            ).alias("camera_null_vehicle_count_rows"),
            *[
                F.sum(F.col(name)).alias(f"total_{name}")
                for name in [*camera_counts, "total_vehicles"]
            ],
            F.sum(
                F.when(
                    ~F.col("camera_missing")
                    & (F.col("total_vehicles") != sum(F.col(n) for n in camera_counts)),
                    1,
                ).otherwise(0)
            ).alias("camera_total_mismatch"),
            F.sum(F.when(~F.col("camera_missing") & negative_camera_count, 1).otherwise(0)).alias(
                "camera_negative_count_rows"
            ),
            F.sum(
                F.when(~F.col("camera_missing") & (F.col("total_vehicles") < 0), 1).otherwise(0)
            ).alias("camera_negative_total_rows"),
            F.sum(
                F.when(~F.col("camera_missing") & invalid_camera_confidence, 1).otherwise(0)
            ).alias("camera_invalid_confidence_rows"),
            F.sum(
                F.when(
                    (F.col("camera_missing") != F.col("camera_event_id").isNull())
                    | (F.col("camera_missing") & camera_missing_fields),
                    1,
                ).otherwise(0)
            ).alias("camera_missing_flag_inconsistency"),
        )
        .first()
        .asDict()
    )
    source_times = {}
    for source in SCHEMAS:
        row = frame.agg(
            F.min(F.when(~F.col(f"{source}_missing"), F.col("scheduled_ts"))).alias("first"),
            F.max(F.when(~F.col(f"{source}_missing"), F.col("scheduled_ts"))).alias("last"),
        ).first()
        source_times[source] = {
            "first_utc": row.first.isoformat() if row.first else None,
            "last_utc": row.last.isoformat() if row.last else None,
            "first_local": (row.first + timedelta(hours=7)).isoformat() if row.first else None,
            "last_local": (row.last + timedelta(hours=7)).isoformat() if row.last else None,
        }
    denominator = expected_per_location * len(coverage)
    return {
        "date": str(day),
        "input_partition_records": inputs,
        "source_observations_after_validation": day_input_counts or {},
        "output_records": count,
        "distinct_gold_primary_keys": frame.select(*PRIMARY_KEY).distinct().count(),
        "duplicate_gold_primary_keys": 0,
        "three_source_full_join_records": joined_count,
        **metrics,
        "join_coverage": metrics["matched"] / metrics["tomtom_records"]
        if metrics["tomtom_records"]
        else None,
        "invalid_non_finite_values": invalid,
        "negative_values": negative,
        "camera_quality": camera_metrics,
        "source_times": source_times,
        "full_join_records": metrics["tomtom_records"]
        + metrics["weather_records"]
        - metrics["matched"],
        "partial_day": expected_per_location < 144,
        "expected_collection_slots": denominator,
        "expected_slots_outside_collection": (144 - expected_per_location) * len(coverage),
        "observed_slots": sum(r.observed_slots for r in coverage),
        "observed_camera_slots": sum(r.observed_camera for r in coverage),
        "matched_all_three_slots": sum(r.matched_all_three for r in coverage),
        "observed_any_source_slots": sum(r.observed_any_source for r in coverage),
        "missing_tomtom_inside_collection": denominator - sum(r.observed_tomtom for r in coverage),
        "missing_weather_inside_collection": denominator
        - sum(r.observed_weather for r in coverage),
        "missing_camera_inside_collection": denominator - sum(r.observed_camera for r in coverage),
        "missing_camera_outside_collection": (144 - expected_per_location) * len(coverage)
        - sum(r.camera_outside_collection for r in coverage),
        "missing_tomtom_outside_collection": (144 - expected_per_location) * len(coverage)
        - sum(r.tomtom_outside_collection for r in coverage),
        "missing_weather_outside_collection": (144 - expected_per_location) * len(coverage)
        - sum(r.weather_outside_collection for r in coverage),
        "full_day_coverage": {
            "tomtom": metrics["tomtom_records"] / count if count else None,
            "weather": metrics["weather_records"] / count if count else None,
            "camera": metrics["camera_records"] / count if count else None,
            "all_three": metrics["matched_all_three"] / count if count else None,
        },
        "collection_window_coverage": {
            "tomtom": sum(r.observed_tomtom for r in coverage) / denominator
            if denominator
            else None,
            "weather": sum(r.observed_weather for r in coverage) / denominator
            if denominator
            else None,
            "camera": sum(r.observed_camera for r in coverage) / denominator
            if denominator
            else None,
            "all_three": sum(r.matched_all_three for r in coverage) / denominator
            if denominator
            else None,
            "at_least_one_source": sum(r.observed_any_source for r in coverage) / denominator
            if denominator
            else None,
        },
        "collection_coverage": sum(r.observed_slots for r in coverage) / denominator
        if denominator
        else None,
        "locations": [
            {
                **r.asDict(),
                "expected_collection_slots": expected_per_location,
                "expected_slots_outside_collection": 144 - expected_per_location,
                "collection_coverage": r.observed_slots / expected_per_location
                if expected_per_location
                else None,
            }
            for r in coverage
        ],
    }


def discover_day(sink, day, collection=None):
    """Tìm các partition cần đọc của cả TomTom và Weather"""
    start, end = (
        collection_intersection(day, collection)
        if collection
        else utc_window(day, "Asia/Ho_Chi_Minh")
    )
    return [
        discover_partition(sink, source, utc_day)
        for source in SCHEMAS
        for utc_day in utc_partition_dates(start, end)
    ]


def read_day(spark, sink, inventories, day, source, mode=None, collection=None):
    """Gộp các partition UTC và lọc đúng ngày Việt Nam"""
    from functools import reduce as fold

    frames = [read_partition(spark, sink, i) for i in inventories if i["source"] == source]
    if source not in SCHEMAS or not frames:
        raise ValueError(f"No discovered Silver partitions for source {source!r} on {day}")
    start, end = (
        collection_intersection(day, collection)
        if collection
        else utc_window(day, "Asia/Ho_Chi_Minh")
    )
    combined = fold(lambda a, b: a.unionByName(b), frames)
    if mode and combined.filter(F.col("data_mode") != mode).limit(1).count():
        raise ValueError("Silver data_mode does not match the selected environment")
    return combined.filter(
        (F.col("scheduled_ts") >= F.lit(start)) & (F.col("scheduled_ts") < F.lit(end))
    )


def resolve_output_prefix(value=None):
    """Return a safe versioned Gold root; legacy Gold is never the default target."""
    raw = (value or os.getenv("GOLD_OUTPUT_PREFIX") or DEFAULT_GOLD_OUTPUT_PREFIX).strip()
    prefix = raw.strip("/")
    parts = prefix.split("/")
    if (
        raw.startswith("/")
        or "\\" in raw
        or "://" in raw
        or not re.fullmatch(r"gold/[A-Za-z0-9][A-Za-z0-9._/-]*", prefix)
        or any(part in {"", ".", ".."} for part in parts)
        or prefix == LEGACY_GOLD_PREFIX
        or any(part.startswith("_") for part in parts[1:])
    ):
        raise ValueError("GOLD_OUTPUT_PREFIX must be a non-reserved versioned prefix under gold/")
    return prefix


def metadata_prefix(output_prefix=None):
    prefix = resolve_output_prefix(output_prefix)
    return f"gold/_metadata/{prefix.removeprefix('gold/')}"


def staging_prefix(day, fingerprint, output_prefix=None):
    prefix = resolve_output_prefix(output_prefix)
    slug = prefix.removeprefix("gold/").replace("/", "__")
    return f"gold/_staging/{slug}/date={day}/input={fingerprint}"


def partition_lock_key(day, output_prefix=None):
    return f"{metadata_prefix(output_prefix)}/date={day}/lock.json"


def input_fingerprint(inventories, day=None, collection=None, output_prefix=None, mode=None):
    from src.gold.schema import SCHEMA_VERSION, TRAFFIC_BASE_SCHEMA

    values = sorted((i["source"], i["date"], i["fingerprint"]) for i in inventories)
    effective_window = None
    if collection and day:
        start, end = collection_intersection(day, collection)
        if (start, end) != utc_window(day, GOLD_TIMEZONE):
            effective_window = [start.isoformat(), end.isoformat()]
    from src.common.location_mapping import resolve_mapping_for_mode

    mapping = resolve_mapping_for_mode(mode or "sample")
    source_schemas = {name: schema.jsonValue() for name, schema in SCHEMAS.items()}
    identity = {
        "data_mode": mode,
        "inputs": values,
        "output_prefix": resolve_output_prefix(output_prefix),
        "gold_schema_version": SCHEMA_VERSION,
        "gold_schema": TRAFFIC_BASE_SCHEMA.jsonValue(),
        "gold_transform_version": GOLD_TRANSFORM_VERSION,
        "silver_schema_version": SILVER_SCHEMA_VERSION,
        "silver_schemas": source_schemas,
        "source_paths": SOURCE_PATHS,
        "join_keys": JOIN_KEYS,
        "slot_minutes": SLOT_MINUTES,
        "timezone": GOLD_TIMEZONE,
        "locations": (mapping["mapping_version"], mapping["location_ids"]),
        "camera_mapping": mapping["camera_mapping"],
        "collection_window": effective_window,
    }
    encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"), default=str).encode()
    return hashlib.sha256(encoded).hexdigest()


def inspect_gold(sink, day, fingerprint, output_prefix=None):
    from src.gold.schema import SCHEMA_VERSION, TRAFFIC_BASE_SCHEMA

    root = resolve_output_prefix(output_prefix)
    out = f"{root}/date={day}"
    marker_key = f"{out}/_SUCCESS.json"
    exists = sink.head(marker_key) is not None
    marker = sink.read_json(marker_key) if exists else None
    files = sink.inventory(out)
    if not exists:
        return {"state": "incomplete" if files else "empty", "files": files}
    if not isinstance(marker, dict):
        return {"state": "inconsistent", "reason": "invalid marker"}
    if (
        marker.get("date") != str(day)
        or marker.get("source") != "traffic_base"
        or marker.get("output_prefix") != root
        or marker.get("schema_version") != SCHEMA_VERSION
        or not marker.get("processing_run_id")
        or not marker.get("publishedAt")
        or type(marker.get("records")) is not int
        or marker["records"] <= 0
        or not marker.get("input_fingerprint")
    ):
        return {"state": "inconsistent", "reason": "marker identity"}
    run_id = marker["processing_run_id"]
    meta = metadata_prefix(root)
    log = sink.read_json(f"{meta}/date={day}/run_{run_id}.json")
    report = sink.read_json(f"{meta}/date={day}/quality_report.json")
    schema = sink.read_json("gold/_metadata/schema/traffic_base_schema.json")
    if not log or not report or schema != TRAFFIC_BASE_SCHEMA.jsonValue():
        return {"state": "inconsistent", "reason": "missing metadata"}
    if log.get("input_fingerprint") != marker["input_fingerprint"]:
        return {"state": "inconsistent", "reason": "marker fingerprint differs"}
    if log.get("output_prefix") != root:
        return {"state": "inconsistent", "reason": "log output prefix differs"}
    if marker["input_fingerprint"] != fingerprint:
        return {"state": "changed_input", "reason": "input/config fingerprint changed"}
    if (
        not files
        or files != log.get("output_inventory")
        or marker.get("records") != report.get("output_records")
        or marker.get("bytes") != sum(item["bytes"] for item in files)
        or marker.get("bytes") != log.get("output_bytes")
    ):
        return {"state": "inconsistent", "reason": "output inventory or report differs"}
    try:
        sink.verify_inventory(files)
    except RuntimeError as exc:
        return {"state": "inconsistent", "reason": str(exc)}
    return {"state": "complete", "marker": marker, "files": files}


def inspect_staging(sink, day, fingerprint, output_prefix=None):
    from src.gold.schema import SCHEMA_VERSION

    stage = staging_prefix(day, fingerprint, output_prefix)
    manifest_key = f"{stage}/_STAGED.json"
    manifest = sink.read_json(manifest_key)
    files = sink.inventory(stage)
    if manifest is None:
        return {"state": "partial" if files else "empty", "prefix": stage, "files": files}
    if (
        not isinstance(manifest, dict)
        or manifest.get("date") != str(day)
        or manifest.get("output_prefix") != resolve_output_prefix(output_prefix)
        or manifest.get("input_fingerprint") != fingerprint
        or manifest.get("schema_version") != SCHEMA_VERSION
        or not manifest.get("processing_run_id")
        or not manifest.get("output_inventory")
        or manifest.get("output_inventory") != files
        or type(manifest.get("records")) is not int
        or manifest["records"] <= 0
    ):
        return {"state": "inconsistent", "prefix": stage, "manifest": manifest}
    try:
        sink.verify_inventory(files)
    except RuntimeError as exc:
        return {"state": "inconsistent", "prefix": stage, "reason": str(exc)}
    return {"state": "complete", "prefix": stage, "manifest": manifest, "files": files}


def _read_inventory(spark, sink, inventory):
    return spark.read.parquet(*[sink.path(item["key"]) for item in inventory])


def _assert_same_rows(left, right, message):
    if left.exceptAll(right).limit(1).count() or right.exceptAll(left).limit(1).count():
        raise RuntimeError(message)


def _write_staging(
    spark, sink, day, inventories, frame, report, run_id, fingerprint, output_prefix
):
    from src.gold.schema import SCHEMA_VERSION

    stage = staging_prefix(day, fingerprint, output_prefix)
    sink.parquet(frame, stage)
    files = sink.inventory(stage)
    if not files:
        raise RuntimeError("Gold staging write produced no Parquet files")
    sink.verify_inventory(files)
    readback = _read_inventory(spark, sink, files)
    records = validate_gold(readback, day)
    if records != report["output_records"]:
        raise RuntimeError("Gold staging read-back count mismatch")
    _assert_same_rows(frame, readback, "Gold staging read-back contents mismatch")
    manifest = {
        "date": str(day),
        "output_prefix": output_prefix,
        "processing_run_id": run_id,
        "input_fingerprint": fingerprint,
        "input_inventory": inventories,
        "output_inventory": files,
        "output_bytes": sum(item["bytes"] for item in files),
        "records": records,
        "schema_version": SCHEMA_VERSION,
        "quality_report": report,
    }
    sink.same_or_create(f"{stage}/_STAGED.json", manifest)
    return {"state": "complete", "prefix": stage, "manifest": manifest, "files": files}


def _publish_staged(spark, sink, day, inventories, fingerprint, staged, collection, output_prefix):
    from src.gold.schema import SCHEMA_VERSION, TRAFFIC_BASE_SCHEMA
    from src.streaming.common.sink import utc_now

    manifest = staged["manifest"]
    staged_frame = _read_inventory(spark, sink, staged["files"])
    if validate_gold(staged_frame, day) != manifest["records"]:
        raise RuntimeError("Staged Gold output failed recovery validation")
    if manifest["input_inventory"] != inventories or manifest["input_fingerprint"] != fingerprint:
        raise RuntimeError("Staged Gold input fingerprint changed; refusing recovery")
    latest = discover_day(sink, day, collection) if collection else discover_day(sink, day)
    if latest != inventories:
        raise RuntimeError("Silver input changed before Gold publication")

    out = f"{output_prefix}/date={day}"
    final_files = sink.publish_files(staged["files"], out)
    final_files = sink.inventory(out)
    expected = {item["key"].rsplit("/", 1)[-1]: item["bytes"] for item in staged["files"]}
    actual = {item["key"].rsplit("/", 1)[-1]: item["bytes"] for item in final_files}
    if actual != expected:
        raise RuntimeError("Published Gold inventory contains missing or unknown files")
    sink.verify_inventory(final_files)
    readback = _read_inventory(spark, sink, final_files)
    if validate_gold(readback, day) != manifest["records"]:
        raise RuntimeError("Published Gold read-back count mismatch")
    _assert_same_rows(staged_frame, readback, "Published Gold read-back contents mismatch")
    latest = discover_day(sink, day, collection) if collection else discover_day(sink, day)
    if latest != inventories:
        raise RuntimeError("Silver input changed during Gold publication")

    meta = metadata_prefix(output_prefix)
    report = manifest["quality_report"]
    sink.same_or_create(
        "gold/_metadata/schema/traffic_base_schema.json", TRAFFIC_BASE_SCHEMA.jsonValue()
    )
    sink.same_or_create(f"{meta}/date={day}/quality_report.json", report)
    log = {
        "date": str(day),
        "output_prefix": output_prefix,
        "processing_run_id": manifest["processing_run_id"],
        "input_fingerprint": fingerprint,
        "input_inventory": inventories,
        "input_uris": [sink.path(file["key"]) for item in inventories for file in item["files"]],
        "staging_prefix": staged["prefix"],
        "staging_inventory": staged["files"],
        "output_inventory": final_files,
        "output_bytes": sum(item["bytes"] for item in final_files),
        "metrics": report,
        "status": "COMPLETED",
    }
    sink.same_or_create(f"{meta}/date={day}/run_{manifest['processing_run_id']}.json", log)
    sink.verify_inventory(final_files)
    marker = {
        "date": str(day),
        "source": "traffic_base",
        "output_prefix": output_prefix,
        "records": manifest["records"],
        "bytes": sum(item["bytes"] for item in final_files),
        "processing_run_id": manifest["processing_run_id"],
        "schema_version": SCHEMA_VERSION,
        "publishedAt": utc_now(),
        "input_fingerprint": fingerprint,
    }
    sink.same_or_create(f"{out}/_SUCCESS.json", marker)
    return {"state": "complete", "marker": marker, "files": final_files}


def _publish_locked(
    spark, sink, day, inventories, frame, report, run_id, collection, output_prefix, fingerprint
):
    final_state = inspect_gold(sink, day, fingerprint, output_prefix)
    if final_state["state"] == "complete":
        return final_state
    if final_state["state"] in {"changed_input", "inconsistent"}:
        raise RuntimeError(f"Refusing Gold overwrite: {final_state}")
    staged = inspect_staging(sink, day, fingerprint, output_prefix)
    if staged["state"] == "inconsistent":
        raise RuntimeError(f"Staged Gold output is inconsistent: {staged}")
    if staged["state"] == "partial":
        if final_state["state"] == "incomplete":
            raise RuntimeError(
                "Final Gold has unknown partial output; refusing cleanup or overwrite"
            )
        sink.remove_prefix(staged["prefix"])
        staged = {"state": "empty", "prefix": staged["prefix"]}
    if staged["state"] == "empty":
        if final_state["state"] == "incomplete":
            raise RuntimeError("Final Gold is incomplete and has no verified staging checkpoint")
        if frame is None or report is None or not run_id:
            raise RuntimeError("No verified staging checkpoint is available for recovery")
        if validate_gold(frame, day) != report["output_records"]:
            raise RuntimeError("Gold frame failed validation before staging")
        staged = _write_staging(
            spark, sink, day, inventories, frame, report, run_id, fingerprint, output_prefix
        )
    elif staged["state"] == "complete":
        if frame is not None:
            staged_frame = _read_inventory(spark, sink, staged["files"])
            _assert_same_rows(
                frame, staged_frame, "Existing staging differs from current Gold frame"
            )
    return _publish_staged(
        spark, sink, day, inventories, fingerprint, staged, collection, output_prefix
    )


def publish(
    spark,
    sink,
    day,
    inventories,
    frame,
    report,
    run_id,
    collection=None,
    output_prefix=None,
    mode=None,
):
    """Stage, verify and create-only publish one Gold date under its lock."""
    root = resolve_output_prefix(output_prefix)
    fingerprint = input_fingerprint(inventories, day, collection, root, mode)
    with sink.lock(partition_lock_key(day, root), run_id):
        return _publish_locked(
            spark, sink, day, inventories, frame, report, run_id, collection, root, fingerprint
        )


def build_gold_day(spark, sink, day, inventories, mode, collection, run_id):
    tomtom = read_day(spark, sink, inventories, day, "tomtom", mode, collection)
    weather = read_day(spark, sink, inventories, day, "weather", mode, collection)
    camera = read_day(spark, sink, inventories, day, "camera", mode, collection)
    for frame, source in ((tomtom, "tomtom"), (weather, "weather"), (camera, "camera")):
        validate_keys(frame, source)
    from src.common.location_mapping import resolve_mapping_from_frames, validate_mapping_frame

    mapping = resolve_mapping_from_frames([tomtom, weather, camera])
    for frame, source in ((tomtom, "tomtom"), (weather, "weather"), (camera, "camera")):
        validate_mapping_frame(frame, source, mapping)
    joined = join_sources(tomtom, weather, camera, camera_mapping=mapping)
    gold_grid = build_grid(joined, day, mapping=mapping, collection=collection)
    gold = transform(gold_grid, run_id, datetime.now(UTC))
    day_counts = {"tomtom": tomtom.count(), "weather": weather.count(), "camera": camera.count()}
    input_counts = {
        source: sum(item["marker"]["records"] for item in inventories if item["source"] == source)
        for source in SCHEMAS
    }
    report = quality_report(
        gold,
        day,
        input_counts,
        day_input_counts=day_counts,
        collection=collection,
        joined_count=joined.count(),
    )
    return gold, report


def process_partition(
    spark, sink, day, mode, collection, output_prefix=None, recover_lock_owner=None
):
    """Skip complete dates or resume from a durable verified staging manifest."""
    root = resolve_output_prefix(output_prefix)
    inventories = discover_day(sink, day, collection)
    fingerprint = input_fingerprint(inventories, day, collection, root, mode)
    run_id = uuid.uuid4().hex
    lock_key = partition_lock_key(day, root)
    preflight = inspect_gold(sink, day, fingerprint, root)
    if preflight["state"] == "complete":
        _partition_status(day, "SKIPPED_COMPLETED", output_prefix=root)
        return preflight
    if preflight["state"] in {"changed_input", "inconsistent"}:
        raise RuntimeError(f"Refusing Gold overwrite: {preflight}")
    if recover_lock_owner and sink.head(lock_key) is not None:
        sink.recover_lock(lock_key, recover_lock_owner)
    with sink.lock(lock_key, run_id):
        state = inspect_gold(sink, day, fingerprint, root)
        if state["state"] == "complete":
            _partition_status(day, "SKIPPED_COMPLETED", output_prefix=root)
            return state
        if state["state"] in {"changed_input", "inconsistent"}:
            raise RuntimeError(f"Refusing Gold overwrite: {state}")
        staged = inspect_staging(sink, day, fingerprint, root)
        if staged["state"] == "inconsistent":
            raise RuntimeError(f"Staged Gold output is inconsistent: {staged}")
        if staged["state"] == "complete":
            _partition_status(day, "RECOVERING", output_prefix=root, checkpoint=staged["prefix"])
            result = _publish_locked(
                spark, sink, day, inventories, None, None, None, collection, root, fingerprint
            )
            _partition_status(day, "COMPLETED", output_prefix=root, recovered=True)
            return result
        if state["state"] == "incomplete":
            raise RuntimeError(
                "Final Gold has partial files without a matching verified staging "
                "checkpoint; refusing overwrite"
            )
        if staged["state"] == "partial":
            _partition_status(day, "RECOVERING", output_prefix=root, checkpoint=staged["prefix"])
            sink.remove_prefix(staged["prefix"])
        _partition_status(day, "RUNNING", output_prefix=root, input_fingerprint=fingerprint)
        frame, report = build_gold_day(spark, sink, day, inventories, mode, collection, run_id)
        result = _publish_locked(
            spark, sink, day, inventories, frame, report, run_id, collection, root, fingerprint
        )
        _partition_status(day, "COMPLETED", output_prefix=root)
        return result


def _partition_status(day, status, **details):
    if status not in {
        "PLANNED",
        "RUNNING",
        "SKIPPED_COMPLETED",
        "RECOVERING",
        "COMPLETED",
        "FAILED",
    }:
        raise ValueError(f"Invalid Gold partition status: {status}")
    record = {"date": str(day), "status": status, **details}
    logger.info("Gold partition status %s", json.dumps(record, sort_keys=True, default=str))
    print(json.dumps(record, sort_keys=True, default=str), flush=True)


def build_spark():
    """Spark Batch with existing Hadoop S3A connectors; no Kafka dependency."""
    import os
    from pathlib import Path

    from pyspark.sql import SparkSession

    from src.common.config import load_runtime_env

    runtime = load_runtime_env()
    master = os.getenv("SPARK_MASTER", "local[2]")
    if master.startswith("local"):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    builder = (
        SparkSession.builder.master(master)
        .appName("traffic-gold")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "2"))
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .config("spark.ui.port", "4040")
    )
    if os.getenv("SPARK_LOCAL_IP") == "0.0.0.0":
        builder = builder.config("spark.driver.host", "127.0.0.1").config(
            "spark.driver.bindAddress", "127.0.0.1"
        )
    jars = os.getenv("SPARK_CONNECTOR_JARS")
    if jars and Path(jars).is_dir():
        jars = ",".join(str(p) for p in sorted(Path(jars).glob("*.jar")))
    if jars:
        builder = builder.config("spark.jars", jars)
    else:
        builder = builder.config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
    for key, value in {
        "endpoint": runtime.r2_endpoint_url,
        "access.key": runtime.r2_access_key_id,
        "secret.key": runtime.r2_secret_access_key,
        "path.style.access": "true",
        "endpoint.region": "auto",
    }.items():
        if not value:
            raise ValueError(f"Missing R2 configuration for {key}")
        builder = builder.config(f"spark.hadoop.fs.s3a.{key}", value)
    return builder.getOrCreate()


def main():
    import argparse
    import os

    from src.common.config import load_runtime_env
    from src.storage.r2_client import create_r2_client
    from src.streaming.common.sink import Sink

    parser = argparse.ArgumentParser(description="Silver → Gold traffic_base")
    parser.add_argument("--env", choices=["sample", "real"], default="sample")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--date")
    group.add_argument("--start-date")
    parser.add_argument("--end-date")
    parser.add_argument(
        "--output-prefix",
        default=os.getenv("GOLD_OUTPUT_PREFIX", DEFAULT_GOLD_OUTPUT_PREFIX),
        help=f"Versioned Gold root (default: {DEFAULT_GOLD_OUTPUT_PREFIX})",
    )
    parser.add_argument(
        "--recover-lock-owner",
        help="Exact lock owner token after verifying the previous writer has stopped",
    )
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    if bool(args.start_date) != bool(args.end_date) or (args.date and args.end_date):
        parser.error("Use --date or both --start-date and --end-date")
    start = date.fromisoformat(args.date or args.start_date)
    end = date.fromisoformat(args.date or args.end_date)
    if start > end:
        parser.error("End date precedes start date")
    if args.recover_lock_owner and not args.write:
        parser.error("--recover-lock-owner requires --write")
    root = resolve_output_prefix(args.output_prefix)
    os.environ["DATASET_ENV"] = args.env
    bucket = load_runtime_env().data_lake_bucket_name
    sink = Sink(client=create_r2_client(), bucket=bucket)
    collection = collection_window(args.env)
    spark = None
    try:
        day = start
        while day <= end:
            try:
                inventory = discover_day(sink, day, collection)
                fingerprint = input_fingerprint(inventory, day, collection, root, args.env)
                state = inspect_gold(sink, day, fingerprint, root)
                if not args.write:
                    staged = inspect_staging(sink, day, fingerprint, root)
                    _partition_status(
                        day,
                        "PLANNED",
                        output_prefix=root,
                        partition_state=state["state"],
                        staging_state=staged["state"],
                        input_fingerprint=fingerprint,
                    )
                else:
                    lock_recovery_used = bool(
                        args.recover_lock_owner
                        and state["state"] != "complete"
                        and sink.head(partition_lock_key(day, root)) is not None
                    )
                    if spark is None and state["state"] != "complete":
                        spark = build_spark()
                    process_partition(
                        spark,
                        sink,
                        day,
                        args.env,
                        collection,
                        output_prefix=root,
                        recover_lock_owner=args.recover_lock_owner,
                    )
                    if lock_recovery_used:
                        args.recover_lock_owner = None
            except Exception as exc:
                if args.write:
                    _partition_status(
                        day,
                        "FAILED",
                        output_prefix=root,
                        error_type=type(exc).__name__,
                    )
                raise
            day += timedelta(days=1)
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
