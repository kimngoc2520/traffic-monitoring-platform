"""Bronze -> Camera Silver. Metadata is validated in Spark, YOLO runs on the driver.

Heavy vision packages are imported lazily, so TomTom/Weather images do not need them.
"""

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from urllib.parse import urlparse

from botocore.exceptions import ClientError
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.streaming.common.quality import common_rules, metadata_columns, validate_and_dedup
from src.streaming.schema.camera_schema import DETECTION_SCHEMA
from src.streaming.schema.common_schema import METADATA_SCHEMA

VEHICLE_CLASSES = {2: "car", 3: "motorcycle", 5: "bus", 7: "truck"}
COUNTS = [f"{name}_count" for name in VEHICLE_CLASSES.values()]
EXTRA = ["camera_id", "image_uri", "stale_indicator"]
WARNINGS = {"no_vehicle_detected": "total_vehicles = 0"}

ENVELOPE = StructType(
    [
        StructField(
            "metadata",
            StructType(METADATA_SCHEMA.fields + [StructField(n, StringType()) for n in EXTRA]),
        ),
        StructField("_corrupt_record", StringType()),
    ]
)

RESULT_SCHEMA = StructType(
    [StructField("event_id", StringType())]
    + [StructField(n, IntegerType()) for n in [*COUNTS, "total_vehicles"]]
    + [
        StructField("avg_confidence", DoubleType()),
        StructField("detections", ArrayType(DETECTION_SCHEMA)),
        StructField("inference_timestamp", TimestampType()),
        StructField("_image_error", StringType()),
    ]
)


def model_settings():
    return {
        "model": os.getenv("YOLO_MODEL_PATH", "yolo11m.pt"),
        "imgsz": int(os.getenv("YOLO_IMGSZ", "960")),
        "conf": float(os.getenv("YOLO_CONF", "0.20")),
    }


def transform_camera(raw, data_mode):
    df = raw.withColumn("_e", F.from_json("raw_json", ENVELOPE)).select(
        "raw_json",
        "_e",
        *metadata_columns(),
        F.col("_e.metadata.source").alias("_source"),
        *[F.col(f"_e.metadata.{n}").alias(n) for n in EXTRA],
    )
    # raw_uri stays optional here: the old camera job never depended on it.
    rules = [r for r in common_rules("camera", data_mode) if r[0] != "MISSING_OR_INVALID_RAW_URI"]
    uri = F.coalesce(F.col("image_uri"), F.lit(""))
    rules += [
        ("MISSING_CAMERA_ID", F.col("camera_id").isNull() | (F.trim("camera_id") == "")),
        ("INVALID_BRONZE_IMAGE_URI", ~(uri.startswith("r2://") & uri.contains("/bronze/"))),
    ]
    return validate_and_dedup(df, rules, [])


def _image_fetcher():
    from src.storage.r2_client import create_r2_client

    client = create_r2_client()

    def fetch(uri):
        parsed = urlparse(uri)
        try:
            body = client.get_object(Bucket=parsed.netloc, Key=parsed.path.lstrip("/"))["Body"]
        except ClientError as exc:
            if exc.response["Error"]["Code"] in {"404", "NoSuchKey"}:
                return None
            # Transient/permission errors fail the run instead of losing the image.
            raise
        try:
            return body.read()
        finally:
            body.close()

    return fetch


def _yolo_detector():
    import cv2
    import numpy as np
    from ultralytics import YOLO

    settings = model_settings()
    model = YOLO(settings["model"])

    def detect(data):
        """Return [(class_id, confidence, x1, y1, x2, y2)], or None for a corrupt image."""
        image = cv2.imdecode(np.frombuffer(data, np.uint8), cv2.IMREAD_COLOR) if data else None
        if image is None:
            return None
        result = model(
            image,
            imgsz=settings["imgsz"],
            conf=settings["conf"],
            classes=list(VEHICLE_CLASSES),
            verbose=False,
        )[0]
        return [
            (int(b.cls[0].item()), float(b.conf[0].item()), *map(float, b.xyxy[0].tolist()))
            for b in result.boxes
        ]

    return detect


def infer(items, fetch, detect):
    """items: [(event_id, image_uri)] -> rows matching RESULT_SCHEMA."""
    rows = []
    with ThreadPoolExecutor(max_workers=8) as pool:
        # Small chunks keep at most 32 images in memory.
        for start in range(0, len(items), 32):
            chunk = items[start : start + 32]
            images = pool.map(fetch, [uri for _, uri in chunk])
            for (event_id, _), data in zip(chunk, images):
                stamp = datetime.now(UTC)
                error = "IMAGE_NOT_FOUND" if data is None else None
                boxes = None if error else detect(data)
                if boxes is None:
                    error = error or "CORRUPT_IMAGE_BYTES"
                    boxes = []
                detections = [
                    (
                        f"{event_id}:{i}",
                        cls,
                        VEHICLE_CLASSES[cls],
                        round(conf, 4),
                        *[round(v, 2) for v in xy],
                    )
                    for i, (cls, conf, *xy) in enumerate(boxes)
                ]
                counts = [sum(d[1] == cls for d in detections) for cls in VEHICLE_CLASSES]
                mean = (
                    round(sum(d[3] for d in detections) / len(detections), 4)
                    if detections
                    else None
                )
                rows.append((event_id, *counts, len(detections), mean, detections, stamp, error))
            print(f"camera inference: {len(rows)}/{len(items)}", flush=True)
    return rows


def enrich_camera(valid, fetch=None, detect=None):
    """Return (enriched valid rows, image failures shaped for quarantine)."""
    items = [(r.event_id, r.image_uri) for r in valid.select("event_id", "image_uri").collect()]
    rows = infer(items, fetch or _image_fetcher(), detect or _yolo_detector()) if items else []
    results = valid.sparkSession.createDataFrame(rows, RESULT_SCHEMA)
    joined = (
        valid.join(results, "event_id")
        .withColumn("observation_id", F.col("event_id"))
        .withColumn("source", F.col("_source"))
        .cache()
    )
    failed = joined.filter(F.col("_image_error").isNotNull()).withColumn(
        "_errors", F.array("_image_error")
    )
    return joined.filter(F.col("_image_error").isNull()), failed


def detections_table(metadata, enriched, run_id, processed_at):
    """One row per box, limited to images that made it into the metadata table."""
    settings = model_settings()
    try:
        from importlib.metadata import version

        model_version = f"ultralytics-{version('ultralytics')}"
    except ImportError:
        model_version = "unknown"
    keys = ["event_id", "camera_id", "location_id", "scheduled_ts", "event_ts"]
    return (
        metadata.select(*keys)
        .join(enriched.select("event_id", "detections", "inference_timestamp"), "event_id")
        .select(F.explode("detections").alias("d"), *keys, "inference_timestamp")
        .select(
            "d.detection_id",
            F.col("event_id").alias("image_id"),
            *keys,
            "d.class_id",
            "d.class_name",
            "d.confidence",
            "d.bbox_x1",
            "d.bbox_y1",
            "d.bbox_x2",
            "d.bbox_y2",
            F.lit(os.path.basename(settings["model"])).alias("model_name"),
            F.lit(model_version).alias("model_version"),
            "inference_timestamp",
            F.lit(processed_at).cast("timestamp").alias("processed_at"),
            F.lit(run_id).alias("processing_run_id"),
        )
    )
