"""Silver to Gold traffic_base batch processing and create-only publication."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime, time, timedelta
from functools import reduce
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

from src.streaming.common.keys import JOIN_KEY_PARTS
from src.streaming.schema.tomtom_schema import TOMTOM_SILVER_SCHEMA
from src.streaming.schema.weather_schema import WEATHER_SILVER_SCHEMA

JOIN_KEYS = tuple(JOIN_KEY_PARTS)
SCHEMAS = {"tomtom": TOMTOM_SILVER_SCHEMA, "weather": WEATHER_SILVER_SCHEMA}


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
    prefix = f"silver/{source}/date={day.isoformat()}"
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
        not marker.get("schema_version")
        or not marker.get("processing_run_id")
        or type(marker.get("batches")) is not int
        or marker["batches"] <= 0
        or type(marker.get("images")) is not int
        or marker["images"] != 0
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


def validate_keys(frame, source: str) -> None:
    """Reject duplicate keys even if all non-key fields happen to be identical."""
    null_key = reduce(lambda a, b: a | b, (F.col(c).isNull() for c in JOIN_KEYS), F.lit(False))
    if frame.filter(null_key).limit(1).count():
        raise ValueError(f"{source}: null composite key")
    if frame.groupBy(*JOIN_KEYS).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{source}: duplicate or conflicting composite keys")


def join_sources(tomtom, weather):
    """Exact FULL JOIN; retain each source as a struct to preserve lineage."""
    validate_keys(tomtom, "tomtom")
    validate_keys(weather, "weather")
    left = tomtom.select(*JOIN_KEYS, F.struct(*[F.col(c) for c in tomtom.columns]).alias("tomtom"))
    right = weather.select(
        *JOIN_KEYS, F.struct(*[F.col(c) for c in weather.columns]).alias("weather")
    )
    return left.join(right, list(JOIN_KEYS), "full")


def configured_locations():
    """Read the current versioned location mapping, without inferring historical membership."""
    import yaml

    from src.common.config import project_root, resolve_config_dir

    config_dir = resolve_config_dir()
    if not config_dir.is_absolute():
        config_dir = project_root() / config_dir
    document = yaml.safe_load((config_dir / "locations.yaml").read_text(encoding="utf-8"))
    version = str(document["mapping_version"])
    locations = [item["location_id"] for item in document["locations"]]
    if not version or len(locations) != 4 or len(set(locations)) != 4:
        raise ValueError("Expected exactly four distinct active configured locations")
    return version, locations


def build_grid(joined, day, mapping=None, collection=None):
    """Grid configured locations for each observed dataset/mapping identity."""
    version, locations = mapping or configured_locations()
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
    if (
        slotted.filter(
            (F.col("mapping_version") != version) | ~F.col("location_id").isin(locations)
        )
        .limit(1)
        .count()
    ):
        raise ValueError("Silver location or mapping_version does not match current configuration")
    identities = slotted.select("data_mode", "dataset_id", "mapping_version").distinct()
    if not identities.limit(1).count():
        raise ValueError("Cannot infer dataset identity from empty inputs")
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
            "camera_missing": F.lit(True),
            "tomtom_event_id": c("tomtom.event_id"),
            "weather_event_id": c("weather.event_id"),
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
    return frame.count()


def quality_report(frame, day, inputs, day_input_counts=None, collection=None):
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
        )
        .first()
        .asDict()
    )
    if day_input_counts and any(
        metrics[f"{source}_records"] != day_input_counts[source] for source in SCHEMAS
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
            F.sum(F.col("tomtom_missing").cast("int")).alias("missing_tomtom"),
            F.sum(F.col("weather_missing").cast("int")).alias("missing_weather"),
            F.sum((F.col("tomtom_missing") & F.col("weather_missing")).cast("int")).alias(
                "missing_both"
            ),
        )
        .orderBy("dataset_id", "mapping_version", "location_id")
        .collect()
    )
    for row in coverage:
        if row.slots != 144:
            raise ValueError("Grid does not have 144 slots per observed identity/location")
    return {
        "date": str(day),
        "input_partition_records": inputs,
        "output_records": count,
        **metrics,
        "join_coverage": metrics["matched"] / metrics["tomtom_records"]
        if metrics["tomtom_records"]
        else None,
        "invalid_non_finite_values": invalid,
        "negative_values": negative,
        "full_join_records": metrics["tomtom_records"]
        + metrics["weather_records"]
        - metrics["matched"],
        "partial_day": expected_per_location < 144,
        "expected_collection_slots": expected_per_location * len(coverage),
        "observed_slots": sum(r.observed_slots for r in coverage),
        "collection_coverage": sum(r.observed_slots for r in coverage)
        / (expected_per_location * len(coverage))
        if coverage
        else None,
        "locations": [
            {
                **r.asDict(),
                "expected_collection_slots": expected_per_location,
                "collection_coverage": r.observed_slots / expected_per_location,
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


def input_fingerprint(inventories, day=None, collection=None):
    values = sorted((i["source"], i["date"], i["fingerprint"]) for i in inventories)
    identity = [values, configured_locations()]
    if collection and day:
        start, end = collection_intersection(day, collection)
        if (start, end) != utc_window(day, "Asia/Ho_Chi_Minh"):
            identity.append([start.isoformat(), end.isoformat()])
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def inspect_gold(sink, day, fingerprint):
    from src.gold.schema import SCHEMA_VERSION, TRAFFIC_BASE_SCHEMA

    out = f"gold/traffic_base/date={day}"
    marker_key = f"{out}/_SUCCESS.json"
    exists = sink.head(marker_key) is not None
    marker = sink.read_json(marker_key) if exists else None
    files = sink.inventory(out)
    if not exists:
        return {"state": "incomplete" if files else "empty"}
    if not isinstance(marker, dict):
        return {"state": "inconsistent", "reason": "invalid marker"}
    if (
        marker.get("date") != str(day)
        or marker.get("source") != "traffic_base"
        or marker.get("schema_version") != SCHEMA_VERSION
        or not marker.get("processing_run_id")
        or not marker.get("publishedAt")
        or type(marker.get("records")) is not int
        or marker["records"] <= 0
    ):
        return {"state": "inconsistent", "reason": "marker identity"}
    run_id = marker.get("processing_run_id")
    log = sink.read_json(
        f"gold/_metadata/processing_logs/traffic_base/date={day}/run_{run_id}.json"
    )
    report = sink.read_json(
        f"gold/_metadata/quality_reports/traffic_base/date={day}/quality_report.json"
    )
    schema = sink.read_json("gold/_metadata/schema/traffic_base_schema.json")
    if not log or not report or schema != TRAFFIC_BASE_SCHEMA.jsonValue():
        return {"state": "inconsistent", "reason": "missing metadata"}
    if log.get("input_fingerprint") != marker.get("input_fingerprint"):
        return {"state": "inconsistent", "reason": "marker fingerprint differs"}
    if log.get("input_fingerprint") != fingerprint:
        return {"state": "changed_input", "reason": "input changed; reprocessing required"}
    if (
        not files
        or files != log.get("output_inventory")
        or marker.get("records") != report.get("output_records")
        or marker.get("bytes") != sum(item["bytes"] for item in files)
    ):
        return {"state": "inconsistent", "reason": "output inventory or report differs"}
    return {"state": "complete", "marker": marker}


def publish(spark, sink, day, inventories, frame, report, run_id, collection=None):
    """Write to an empty prefix under a lock; create marker after validated read-back."""
    from src.gold.schema import SCHEMA_VERSION, TRAFFIC_BASE_SCHEMA
    from src.streaming.common.sink import utc_now

    fingerprint = (
        input_fingerprint(inventories, day, collection)
        if collection
        else input_fingerprint(inventories)
    )
    out = f"gold/traffic_base/date={day}"
    lock = f"gold/_metadata/processing_logs/traffic_base/date={day}/lock.json"
    with sink.lock(lock, run_id):
        state = inspect_gold(sink, day, fingerprint)
        if state["state"] == "complete":
            return state
        if state["state"] != "empty":
            raise RuntimeError(f"Refusing Gold overwrite: {state}")
        if (
            discover_day(sink, day, collection) if collection else discover_day(sink, day)
        ) != inventories:
            raise RuntimeError("Silver input changed before Gold publication")
        # Write only into an empty final prefix. A failed write remains unpublished
        # and requires operator recovery; no existing Parquet is overwritten.
        sink.parquet(frame, out)
        output = sink.inventory(out)
        if not output:
            raise RuntimeError("No Gold Parquet files")
        readback = spark.read.parquet(*[sink.path(f["key"]) for f in output])
        if validate_gold(readback, day) != report["output_records"]:
            raise RuntimeError("Published Gold read-back count mismatch")
        if frame.exceptAll(readback).limit(1).count() or readback.exceptAll(frame).limit(1).count():
            raise RuntimeError("Published Gold read-back contents mismatch")
        if (
            discover_day(sink, day, collection) if collection else discover_day(sink, day)
        ) != inventories:
            raise RuntimeError("Silver input changed during Gold publication")
        sink.same_or_create(
            "gold/_metadata/schema/traffic_base_schema.json", TRAFFIC_BASE_SCHEMA.jsonValue()
        )
        sink.same_or_create(
            f"gold/_metadata/quality_reports/traffic_base/date={day}/quality_report.json", report
        )
        log = {
            "date": str(day),
            "processing_run_id": run_id,
            "input_fingerprint": fingerprint,
            "input_inventory": inventories,
            "input_uris": [
                sink.path(f["key"]) for inventory in inventories for f in inventory["files"]
            ],
            "output_inventory": output,
            "metrics": report,
        }
        sink.same_or_create(
            f"gold/_metadata/processing_logs/traffic_base/date={day}/run_{run_id}.json", log
        )
        sink.verify_inventory(output)
        marker = {
            "date": str(day),
            "source": "traffic_base",
            "records": report["output_records"],
            "bytes": sum(item["bytes"] for item in output),
            "processing_run_id": run_id,
            "schema_version": SCHEMA_VERSION,
            "publishedAt": utc_now(),
            "input_fingerprint": fingerprint,
        }
        sink.same_or_create(f"{out}/_SUCCESS.json", marker)
        return {"state": "complete", "marker": marker}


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
    import uuid

    from src.common.config import load_runtime_env
    from src.storage.r2_client import create_r2_client
    from src.streaming.common.sink import Sink

    parser = argparse.ArgumentParser(description="Silver → Gold traffic_base")
    parser.add_argument("--env", choices=["sample", "real"], default="sample")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--date")
    group.add_argument("--start-date")
    parser.add_argument("--end-date")
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    if bool(args.start_date) != bool(args.end_date) or (args.date and args.end_date):
        parser.error("Use --date or both --start-date and --end-date")
    start = date.fromisoformat(args.date or args.start_date)
    end = date.fromisoformat(args.date or args.end_date)
    if start > end:
        parser.error("End date precedes start date")
    os.environ["DATASET_ENV"] = args.env
    bucket = load_runtime_env().data_lake_bucket_name
    sink = Sink(client=create_r2_client(), bucket=bucket)
    collection = collection_window(args.env)
    spark = None
    try:
        day = start
        while day <= end:
            inventory = discover_day(sink, day, collection)
            state = inspect_gold(sink, day, input_fingerprint(inventory, day, collection))
            print(
                json.dumps(
                    {"day": str(day), "state": state["state"], "input": inventory}, default=str
                )
            )
            if state["state"] not in {"empty", "complete"}:
                raise RuntimeError(f"Gold cannot proceed: {state}")
            if args.write and state["state"] == "empty":
                spark = spark or build_spark()
                t = read_day(spark, sink, inventory, day, "tomtom", args.env, collection)
                w = read_day(spark, sink, inventory, day, "weather", args.env, collection)
                run_id = uuid.uuid4().hex
                frame = transform(
                    build_grid(join_sources(t, w), day, collection=collection),
                    run_id,
                    datetime.now(UTC),
                )
                report = quality_report(
                    frame,
                    day,
                    {
                        s: sum(i["marker"]["records"] for i in inventory if i["source"] == s)
                        for s in SCHEMAS
                    },
                    day_input_counts={"tomtom": t.count(), "weather": w.count()},
                    collection=collection,
                )
                print(
                    json.dumps(
                        publish(spark, sink, day, inventory, frame, report, run_id, collection),
                        default=str,
                    )
                )
            day += timedelta(days=1)
    finally:
        if spark:
            spark.stop()


if __name__ == "__main__":
    main()
