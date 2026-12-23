import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
import tempfile
from urllib.parse import urlparse

import boto3
import cv2
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)
import ultralytics
from ultralytics import YOLO

from silver.config import (
    R2_ACCESS_KEY_ID,
    R2_BRONZE_BUCKET,
    R2_ENDPOINT_URL,
    R2_SECRET_ACCESS_KEY,
    R2_SILVER_BUCKET,
    VEHICLE_CLASSES,
    YOLO_CONF,
    YOLO_IMGSZ,
    YOLO_MODEL_PATH,
    create_spark_session,
)

MODEL_NAME = os.path.basename(YOLO_MODEL_PATH)
MODEL_VERSION = f"ultralytics-{ultralytics.__version__}"

PA_ENRICHED_SCHEMA = pa.schema([
    ("observation_id", pa.string()),
    ("event_id", pa.string()),
    ("schema_version", pa.string()),
    ("dataset_id", pa.string()),
    ("location_id", pa.string()),
    ("mapping_version", pa.string()),
    ("camera_id", pa.string()),
    ("time_slot", pa.string()),
    ("scheduled_ts", pa.timestamp("us", tz="UTC")),
    ("event_ts", pa.timestamp("us", tz="UTC")),
    ("fetched_ts", pa.timestamp("us", tz="UTC")),
    ("source", pa.string()),
    ("data_mode", pa.string()),
    ("bronze_uri", pa.string()),
    ("image_uri", pa.string()),
    ("stale_indicator", pa.string()),
    ("is_valid", pa.bool_()),
    ("dq_reason", pa.string()),
    ("car_count", pa.int32()),
    ("motorcycle_count", pa.int32()),
    ("bus_count", pa.int32()),
    ("truck_count", pa.int32()),
    ("total_vehicles", pa.int32()),
    ("avg_confidence", pa.float64()),
    ("inference_timestamp", pa.timestamp("us", tz="UTC")),
    ("processed_at", pa.timestamp("us", tz="UTC")),
    ("processing_run_id", pa.string()),
    ("detections_json", pa.string()),
])

DETECTION_ARRAY_SCHEMA = ArrayType(StructType([
    StructField("detection_id", StringType(), False),
    StructField("class_id", IntegerType(), False),
    StructField("class_name", StringType(), False),
    StructField("confidence", DoubleType(), False),
    StructField("bbox_x1", DoubleType(), False),
    StructField("bbox_y1", DoubleType(), False),
    StructField("bbox_x2", DoubleType(), False),
    StructField("bbox_y2", DoubleType(), False),
]))

CAMERA_SCHEMA_DOC = {
    "source": "camera",
    "version": "1.0",
    "join_keys": ["location_id", "time_slot"],
    "tables": {
        "silver/camera/metadata": {
            "primary_key": "observation_id",
            "partition_by": ["date"],
            "columns": [
                {"name": "observation_id", "type": "STRING"},
                {"name": "event_id", "type": "STRING"},
                {"name": "schema_version", "type": "STRING"},
                {"name": "dataset_id", "type": "STRING"},
                {"name": "location_id", "type": "STRING"},
                {"name": "mapping_version", "type": "STRING"},
                {"name": "camera_id", "type": "STRING"},
                {"name": "time_slot", "type": "STRING"},
                {"name": "scheduled_ts", "type": "TIMESTAMP"},
                {"name": "event_ts", "type": "TIMESTAMP"},
                {"name": "fetched_ts", "type": "TIMESTAMP"},
                {"name": "source", "type": "STRING"},
                {"name": "data_mode", "type": "STRING"},
                {"name": "bronze_uri", "type": "STRING"},
                {"name": "image_uri", "type": "STRING"},
                {"name": "stale_indicator", "type": "STRING"},
                {"name": "car_count", "type": "INTEGER"},
                {"name": "motorcycle_count", "type": "INTEGER"},
                {"name": "bus_count", "type": "INTEGER"},
                {"name": "truck_count", "type": "INTEGER"},
                {"name": "total_vehicles", "type": "INTEGER"},
                {"name": "avg_confidence", "type": "DOUBLE"},
                {"name": "processed_at", "type": "TIMESTAMP"},
                {"name": "processing_run_id", "type": "STRING"},
            ],
        },
        "silver/camera/detections": {
            "primary_key": "detection_id",
            "partition_by": ["date"],
            "columns": [
                {"name": "detection_id", "type": "STRING"},
                {"name": "image_id", "type": "STRING"},
                {"name": "event_id", "type": "STRING"},
                {"name": "camera_id", "type": "STRING"},
                {"name": "location_id", "type": "STRING"},
                {"name": "time_slot", "type": "STRING"},
                {"name": "scheduled_ts", "type": "TIMESTAMP"},
                {"name": "event_ts", "type": "TIMESTAMP"},
                {"name": "class_id", "type": "INTEGER"},
                {"name": "class_name", "type": "STRING"},
                {"name": "confidence", "type": "DOUBLE"},
                {"name": "bbox_x1", "type": "DOUBLE"},
                {"name": "bbox_y1", "type": "DOUBLE"},
                {"name": "bbox_x2", "type": "DOUBLE"},
                {"name": "bbox_y2", "type": "DOUBLE"},
                {"name": "model_name", "type": "STRING"},
                {"name": "model_version", "type": "STRING"},
                {"name": "inference_timestamp", "type": "TIMESTAMP"},
                {"name": "processed_at", "type": "TIMESTAMP"},
                {"name": "processing_run_id", "type": "STRING"},
            ],
        },
    },
}


def get_r2_client():
    return boto3.client(
        "s3",
        endpoint_url=R2_ENDPOINT_URL,
        aws_access_key_id=R2_ACCESS_KEY_ID,
        aws_secret_access_key=R2_SECRET_ACCESS_KEY,
    )


def object_exists(s3_client, bucket: str, key: str) -> bool:
    try:
        s3_client.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False


def put_json(s3_client, bucket: str, key: str, payload: dict) -> None:
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )


def get_next_run_info(s3_client, bucket: str, date_str: str) -> tuple[str, str]:
    prefix = f"silver/_metadata/processing_logs/camera/date={date_str}/"
    resp = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    existing = [
        o["Key"] for o in resp.get("Contents", [])
        if o["Key"].split("/")[-1].startswith("run_") and o["Key"].endswith(".json")
    ]
    seq = len(existing) + 1
    compact_date = date_str.replace("-", "")
    run_id = f"silver_camera_{compact_date}_{seq:03d}"
    log_key = f"{prefix}run_{seq:03d}.json"
    return run_id, log_key


def list_jsonl_paths(bronze_bucket: str, date_str: str) -> list[str]:
    r2 = get_r2_client()
    paginator = r2.get_paginator("list_objects_v2")
    prefix = f"bronze/camera/date={date_str}/"
    paths = []
    for page in paginator.paginate(Bucket=bronze_bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".jsonl"):
                paths.append(f"s3a://{bronze_bucket}/{obj['Key']}")
    return sorted(paths)


def list_pending_dates(bronze_bucket: str, silver_bucket: str) -> list[str]:
    r2 = get_r2_client()
    bronze_resp = r2.list_objects_v2(Bucket=bronze_bucket, Prefix="bronze/camera/", Delimiter="/")
    pending = []
    for p in bronze_resp.get("CommonPrefixes", []):
        if "date=" not in p["Prefix"]:
            continue
        date_str = p["Prefix"].split("date=")[1].rstrip("/")
        bronze_ready = object_exists(r2, bronze_bucket, f"bronze/camera/date={date_str}/_SUCCESS.json")
        silver_done = object_exists(r2, silver_bucket, f"silver/camera/metadata/date={date_str}/_SUCCESS.json")
        if bronze_ready and not silver_done:
            pending.append(date_str)
    return sorted(pending)


def parse_utc_str(ts_str: str | None) -> datetime | None:
    if not ts_str:
        return None
    return datetime.strptime(ts_str, "%Y-%m-%dT%H:%M:%S.%fZ").replace(tzinfo=timezone.utc)


def safe_col(df, name: str):
    return F.col(name) if name in df.columns else F.lit(None).cast(StringType())


def fetch_image_bytes(r2_client, image_uri: str) -> tuple[bytes | None, str | None]:
    try:
        parsed = urlparse(image_uri)
        img_bytes = r2_client.get_object(
            Bucket=parsed.netloc,
            Key=parsed.path.lstrip("/"),
        )["Body"].read()
        return img_bytes, None
    except Exception as exc:
        return None, f"IMAGE_FETCH_ERROR:{type(exc).__name__}"


def run_yolo_batch(meta_rows: list, run_id: str, processed_at: datetime) -> list[dict]:
    r2 = get_r2_client()
    model = YOLO(os.path.abspath(YOLO_MODEL_PATH))
    class_ids = list(VEHICLE_CLASSES.keys())

    fetched_map: dict[int, tuple[bytes | None, str | None]] = {}
    valid_indices = [i for i, r in enumerate(meta_rows) if r.meta_valid]

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {
            pool.submit(fetch_image_bytes, r2, meta_rows[i].image_uri): i
            for i in valid_indices
        }
        for future, idx in futures.items():
            fetched_map[idx] = future.result()

    enriched_rows = []
    total = len(meta_rows)
    for i, row in enumerate(meta_rows):
        counts = {"car": 0, "motorcycle": 0, "bus": 0, "truck": 0}
        detections = []
        is_valid = bool(row.meta_valid)
        dq_reason = row.meta_dq_reason
        avg_conf = None
        infer_ts = None

        if is_valid:
            img_bytes, fetch_err = fetched_map.get(i, (None, "MISSING_FETCH_RESULT"))
            if fetch_err is not None or img_bytes is None:
                is_valid = False
                dq_reason = fetch_err
            else:
                img = cv2.imdecode(np.frombuffer(img_bytes, np.uint8), cv2.IMREAD_COLOR)
                if img is None:
                    is_valid = False
                    dq_reason = "CORRUPT_IMAGE_BYTES"
                else:
                    infer_ts = datetime.now(timezone.utc)
                    res = model(
                        img,
                        imgsz=YOLO_IMGSZ,
                        conf=YOLO_CONF,
                        classes=class_ids,
                        verbose=False,
                    )[0]
                    confs = []
                    for det_idx, box in enumerate(res.boxes):
                        cls_id = int(box.cls[0].item())
                        cls_name = VEHICLE_CLASSES[cls_id]
                        conf_val = round(float(box.conf[0].item()), 4)
                        x1, y1, x2, y2 = [round(float(v), 2) for v in box.xyxy[0].tolist()]
                        counts[cls_name] += 1
                        confs.append(conf_val)
                        detections.append({
                            "detection_id": f"{row.event_id}:{det_idx}",
                            "class_id": cls_id,
                            "class_name": cls_name,
                            "confidence": conf_val,
                            "bbox_x1": x1,
                            "bbox_y1": y1,
                            "bbox_x2": x2,
                            "bbox_y2": y2,
                        })
                    if confs:
                        avg_conf = round(sum(confs) / len(confs), 4)

        enriched_rows.append({
            "observation_id": row.event_id,
            "event_id": row.event_id,
            "schema_version": row.schema_version,
            "dataset_id": row.dataset_id,
            "location_id": row.location_id,
            "mapping_version": row.mapping_version,
            "camera_id": row.camera_id,
            "time_slot": row.time_slot,
            "scheduled_ts": parse_utc_str(row.scheduled_ts_str),
            "event_ts": parse_utc_str(row.event_ts_str),
            "fetched_ts": parse_utc_str(row.fetched_ts_str),
            "source": row.source,
            "data_mode": row.data_mode,
            "bronze_uri": row.bronze_uri,
            "image_uri": row.image_uri,
            "stale_indicator": row.stale_indicator,
            "is_valid": is_valid,
            "dq_reason": dq_reason,
            "car_count": counts["car"],
            "motorcycle_count": counts["motorcycle"],
            "bus_count": counts["bus"],
            "truck_count": counts["truck"],
            "total_vehicles": sum(counts.values()),
            "avg_confidence": avg_conf,
            "inference_timestamp": infer_ts,
            "processed_at": processed_at,
            "processing_run_id": run_id,
            "detections_json": json.dumps(detections),
        })

        if (i + 1) % 50 == 0 or (i + 1) == total:
            print(f"  -> Đã xử lý YOLO: {i + 1}/{total} ảnh")

    return enriched_rows


def run_for_date(
    spark,
    bronze_bucket: str,
    silver_bucket: str,
    date_str: str,
    limit: int | None = None,
) -> None:
    started_at = datetime.now(timezone.utc)
    r2 = get_r2_client()
    run_id, log_key = get_next_run_info(r2, silver_bucket, date_str)

    jsonl_paths = list_jsonl_paths(bronze_bucket, date_str)
    if not jsonl_paths:
        print(f"[{date_str}] Không tìm thấy file .jsonl nào trong {bronze_bucket}/bronze/camera/date={date_str}/")
        return

    print(f"[{date_str}] Tìm thấy {len(jsonl_paths)} file JSONL (Run: {run_id}). Đang chuẩn hóa metadata...")
    raw_df = (
        spark.read.json(jsonl_paths)
        .withColumn("_bronze_uri", F.regexp_replace(F.input_file_name(), "^s3a://", "r2://"))
        .select("metadata.*", "_bronze_uri")
    )

    if limit is not None:
        raw_df = raw_df.limit(limit)

    raw_df = raw_df.cache()
    input_records = raw_df.count()

    dedup_df = raw_df.dropDuplicates(["event_id"])
    dedup_records = dedup_df.count()
    duplicate_records = input_records - dedup_records

    raw_sched_ts = F.to_timestamp(
        F.coalesce(safe_col(dedup_df, "scheduled_ts"), safe_col(dedup_df, "event_ts"), safe_col(dedup_df, "fetched_ts"))
    )
    sched_minute_ts = F.date_trunc("minute", raw_sched_ts)
    ev_ts = F.to_timestamp(F.coalesce(safe_col(dedup_df, "event_ts"), raw_sched_ts))
    ft_ts = F.to_timestamp(F.coalesce(safe_col(dedup_df, "fetched_ts"), raw_sched_ts))

    # Khóa JOIN chuẩn khung 10 phút đồng bộ với TomTom & Weather
    time_slot_col = F.date_format(
        F.from_unixtime(F.floor(F.unix_timestamp(raw_sched_ts) / 600) * 600),
        "yyyy-MM-dd'T'HH:mm:ss'Z'",
    )

    meta_df = (
        dedup_df
        .withColumn(
            "meta_dq_reason",
            F.when(
                safe_col(dedup_df, "event_id").isNull()
                | safe_col(dedup_df, "location_id").isNull()
                | safe_col(dedup_df, "camera_id").isNull(),
                F.lit("MISSING_PRIMARY_KEY"),
            )
            .when(sched_minute_ts.isNull(), F.lit("INVALID_TIMESTAMP"))
            .when(
                safe_col(dedup_df, "image_uri").isNull()
                | (~safe_col(dedup_df, "image_uri").startswith("r2://"))
                | (~safe_col(dedup_df, "image_uri").contains("/bronze/")),
                F.lit("INVALID_BRONZE_IMAGE_URI"),
            )
            .otherwise(F.lit(None)),
        )
        .withColumn("meta_valid", F.col("meta_dq_reason").isNull())
        .select(
            safe_col(dedup_df, "event_id").alias("event_id"),
            safe_col(dedup_df, "schema_version").alias("schema_version"),
            safe_col(dedup_df, "dataset_id").alias("dataset_id"),
            safe_col(dedup_df, "location_id").alias("location_id"),
            safe_col(dedup_df, "mapping_version").alias("mapping_version"),
            safe_col(dedup_df, "camera_id").alias("camera_id"),
            time_slot_col.alias("time_slot"),
            F.date_format(sched_minute_ts, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("scheduled_ts_str"),
            F.date_format(ev_ts, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("event_ts_str"),
            F.date_format(ft_ts, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("fetched_ts_str"),
            safe_col(dedup_df, "source").alias("source"),
            safe_col(dedup_df, "data_mode").alias("data_mode"),
            F.col("_bronze_uri").alias("bronze_uri"),
            safe_col(dedup_df, "image_uri").alias("image_uri"),
            safe_col(dedup_df, "stale_indicator").alias("stale_indicator"),
            "meta_valid",
            "meta_dq_reason",
        )
    )

    meta_rows = meta_df.collect()
    raw_df.unpersist()

    if not meta_rows:
        print(f"[{date_str}] Không có bản ghi nào để xử lý.")
        return

    processed_at = datetime.now(timezone.utc)
    enriched_rows = run_yolo_batch(meta_rows, run_id, processed_at)

    fd, tmp_parquet = tempfile.mkstemp(suffix=".parquet", prefix=f"silver_{date_str}_")
    os.close(fd)
    try:
        pa_table = pa.Table.from_pylist(enriched_rows, schema=PA_ENRICHED_SCHEMA)
        pq.write_table(pa_table, tmp_parquet)

        enriched_df = spark.read.parquet(tmp_parquet).cache()

        valid_df = enriched_df.filter(F.col("is_valid") == True)
        invalid_df = enriched_df.filter(F.col("is_valid") == False)

        valid_records = valid_df.count()
        invalid_records = invalid_df.count()
        null_records = invalid_df.filter(
            F.col("dq_reason").isin("MISSING_PRIMARY_KEY", "INVALID_TIMESTAMP")
        ).count()

        # 1. Ghi Silver Camera Metadata (chỉ bản ghi sạch)
        silver_meta_df = valid_df.drop("is_valid", "dq_reason", "inference_timestamp", "detections_json")
        meta_out = f"s3a://{silver_bucket}/silver/camera/metadata/date={date_str}/"
        silver_meta_df.write.mode("overwrite").parquet(meta_out)

        # 2. Ghi Silver Camera Detections (kết quả YOLO)
        silver_det_df = (
            valid_df
            .withColumn("det", F.explode(F.from_json(F.col("detections_json"), DETECTION_ARRAY_SCHEMA)))
            .select(
                F.col("det.detection_id").alias("detection_id"),
                F.col("event_id").alias("image_id"),
                "event_id",
                "camera_id",
                "location_id",
                "time_slot",
                "scheduled_ts",
                "event_ts",
                F.col("det.class_id").alias("class_id"),
                F.col("det.class_name").alias("class_name"),
                F.col("det.confidence").alias("confidence"),
                F.col("det.bbox_x1").alias("bbox_x1"),
                F.col("det.bbox_y1").alias("bbox_y1"),
                F.col("det.bbox_x2").alias("bbox_x2"),
                F.col("det.bbox_y2").alias("bbox_y2"),
                F.lit(MODEL_NAME).alias("model_name"),
                F.lit(MODEL_VERSION).alias("model_version"),
                "inference_timestamp",
                "processed_at",
                "processing_run_id",
            )
        )
        det_out = f"s3a://{silver_bucket}/silver/camera/detections/date={date_str}/"
        silver_det_df.write.mode("overwrite").parquet(det_out)
        det_records = silver_det_df.count()

        # 3. Tách dữ liệu lỗi sang _quarantine/ nếu có
        if invalid_records > 0:
            quarantine_df = invalid_df.drop("detections_json")
            quarantine_out = f"s3a://{silver_bucket}/silver/_quarantine/camera/date={date_str}/"
            quarantine_df.write.mode("overwrite").parquet(quarantine_out)

        completed_at = datetime.now(timezone.utc)
        print(
            f"[{date_str}] Hoàn tất! Input: {input_records} | Valid: {valid_records} | "
            f"Quarantine: {invalid_records} | Detections: {det_records} xe"
        )

        (
            silver_meta_df
            .filter(F.col("total_vehicles") > 0)
            .orderBy(F.desc("total_vehicles"))
            .select(
                "location_id",
                "time_slot",
                "car_count",
                "motorcycle_count",
                "bus_count",
                "truck_count",
                "total_vehicles",
                "bronze_uri",
            )
            .show(5, truncate=False)
        )

        # 4. Ghi _metadata/ (schema, quality_report, processing_log) và _SUCCESS.json
        if limit is None:
            put_json(r2, silver_bucket, "silver/_metadata/schema/camera_schema.json", CAMERA_SCHEMA_DOC)

            quality_status = "PASSED" if invalid_records == 0 else ("WARNING" if valid_records > 0 else "FAILED")
            quality_report = {
                "source": "camera",
                "date": date_str,
                "run_id": run_id,
                "total_records": input_records,
                "valid_records": valid_records,
                "invalid_records": invalid_records,
                "duplicate_records": duplicate_records,
                "null_records": null_records,
                "total_detections": det_records,
                "quality_status": quality_status,
            }
            put_json(
                r2,
                silver_bucket,
                f"silver/_metadata/quality_reports/camera/date={date_str}/quality_report.json",
                quality_report,
            )

            processing_log = {
                "run_id": run_id,
                "source": "camera",
                "processing_date": date_str,
                "started_at": started_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "completed_at": completed_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "input_records": input_records,
                "output_records": valid_records,
                "rejected_records": invalid_records,
                "total_detections": det_records,
                "model_name": MODEL_NAME,
                "model_version": MODEL_VERSION,
                "status": "SUCCESS",
            }
            put_json(r2, silver_bucket, log_key, processing_log)

            success_payload = {
                "date": date_str,
                "run_id": run_id,
                "status": "SUCCESS",
                "valid_records": valid_records,
                "total_detections": det_records,
                "completed_at": completed_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            for table in ("metadata", "detections"):
                put_json(r2, silver_bucket, f"silver/camera/{table}/date={date_str}/_SUCCESS.json", success_payload)

            print(f"[{date_str}] Đã ghi đủ _metadata/ (schema, quality_report, {os.path.basename(log_key)}) và _SUCCESS.json.")
        else:
            print(f"[{date_str}] Bỏ qua _metadata/ và _SUCCESS.json do đang chạy --limit {limit}.")

        enriched_df.unpersist()
    finally:
        if os.path.exists(tmp_parquet):
            os.remove(tmp_parquet)


def main():
    parser = argparse.ArgumentParser(description="Silver Camera + YOLO11s Pipeline (Cloudflare R2)")
    parser.add_argument("--date", type=str, help="Chạy một ngày cụ thể (YYYY-MM-DD)")
    parser.add_argument("--auto", action="store_true", help="Tự động chạy các ngày mới chưa có ở Silver")
    parser.add_argument("--limit", type=int, default=None, help="Giới hạn số ảnh để test nhanh")
    args = parser.parse_args()

    spark = create_spark_session()
    try:
        if args.date:
            run_for_date(spark, R2_BRONZE_BUCKET, R2_SILVER_BUCKET, args.date, limit=args.limit)
        elif args.auto:
            pending = list_pending_dates(R2_BRONZE_BUCKET, R2_SILVER_BUCKET)
            print("Các ngày chờ xử lý trên R2:", pending)
            for d in pending:
                run_for_date(spark, R2_BRONZE_BUCKET, R2_SILVER_BUCKET, d, limit=args.limit)
        else:
            parser.print_help()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()