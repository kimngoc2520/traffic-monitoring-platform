"""Silver batch job: Bronze on Cloudflare R2 -> Spark -> Silver on MinIO.

Flow (each step is recorded in the processing log):
  open_bronze -> skip check -> stage Bronze in MinIO (streamed, not held in RAM)
  -> Spark transform -> reconcile counts -> quarantine + quality report
  -> write Silver to staging -> validate staging -> publish (reversible swap) -> marker
"""
import argparse
import os
import time
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType

from src.streaming.common.bronze_reader import open_bronze
from src.streaming.common.sink import Sink
from src.streaming.processors import tomtom_processor, weather_processor
from src.streaming.schema.tomtom_schema import TOMTOM_SILVER_SCHEMA
from src.streaming.schema.weather_schema import WEATHER_SILVER_SCHEMA

SILVER_SCHEMA_VERSION = "1.0"
SOURCES = {
    "tomtom": (tomtom_processor.transform_tomtom, TOMTOM_SILVER_SCHEMA, tomtom_processor.WARNINGS),
    "weather": (weather_processor.transform_weather, WEATHER_SILVER_SCHEMA, weather_processor.WARNINGS),
}


def build_spark():
    builder = (SparkSession.builder.appName("traffic-silver")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false"))
    if os.environ.get("SPARK_MASTER"):
        builder = builder.master(os.environ["SPARK_MASTER"])
    if not os.environ.get("SILVER_ROOT"):  # MinIO
        secure = os.environ.get("MINIO_SECURE", "false").lower()
        # 3.3.4 matches the Hadoop bundled with Spark 3.5.x
        builder = builder.config(
            "spark.jars",
            "/opt/spark/jars/hadoop-aws-3.3.4.jar,"
            "/opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar"
        )
        for key, value in {
            "endpoint": os.environ["MINIO_ENDPOINT"],
            "access.key": os.environ["MINIO_ACCESS_KEY"],
            "secret.key": os.environ["MINIO_SECRET_KEY"],
            "path.style.access": "true",
            "connection.ssl.enabled": secure,
        }.items():
            builder = builder.config(f"spark.hadoop.fs.s3a.{key}", value)
    return builder.getOrCreate()


def quality_stats(valid, schema, warnings):
    """One aggregation pass over the Silver rows: completeness, plausibility, warnings."""
    names = [f.name for f in schema.fields]
    numeric = [f.name for f in schema.fields
               if isinstance(f.dataType, (DoubleType, IntegerType, LongType))]
    aggs = [F.count(F.when(F.col(n).isNull(), 1)).alias(f"null__{n}") for n in names]
    aggs += [F.min(n).alias(f"min__{n}") for n in numeric]
    aggs += [F.max(n).alias(f"max__{n}") for n in numeric]
    aggs += [F.count(F.when(F.expr(e), 1)).alias(f"warn__{k}") for k, e in warnings.items()]
    aggs += [F.count("*").alias("_rows"), F.countDistinct("event_id").alias("_distinct_ids")]
    row = valid.agg(*aggs).first().asDict()
    rows = row["_rows"] or 0
    return {
        "completeness": {n: {"null_count": row[f"null__{n}"],
                             "null_rate": round(row[f"null__{n}"] / rows, 6) if rows else None}
                         for n in names},
        "plausibility_ranges": {n: {"min": row[f"min__{n}"], "max": row[f"max__{n}"]}
                                for n in numeric},
        "uniqueness": {"rows": rows, "distinct_event_ids": row["_distinct_ids"],
                       "duplicate_event_ids_in_silver": rows - row["_distinct_ids"]},
        "warnings": {k: row[f"warn__{k}"] for k in warnings},
    }


def run_silver(spark, source, run_date, force=False):
    date.fromisoformat(run_date)
    transform, schema, warnings = SOURCES[source]
    data_mode = os.environ["DATA_MODE"]  # "sample" or "real"
    root = os.environ.get("SILVER_ROOT") or f"s3a://{os.environ['MINIO_BUCKET']}"
    sink = Sink(spark, root)

    run_id, started = str(uuid.uuid4()), time.time()
    part = f"date={run_date}"
    meta = "silver/_metadata"
    out = f"silver/{source}/{part}"
    staging = f"silver/_staging/{source}/{part}/run_id={run_id}"
    bronze_stage_dir = f"silver/_staging/_bronze/{source}/{part}/run_id={run_id}"
    backup = f"silver/_backup/{source}/{part}"
    q_stage = f"silver/_staging/_quarantine/{source}/{part}/run_id={run_id}"
    q_final = f"silver/_quarantine/{source}/{part}"
    q_backup = f"silver/_backup/_quarantine/{source}/{part}"
    q_failed = f"silver/_quarantine_failed/{source}/{part}/run_id={run_id}"
    report_path = f"{meta}/quality_reports/{source}/{part}/quality_report.json"
    report = None
    marker = f"{out}/_SUCCESS.json"
    checkpoint = f"{meta}/checkpoints/{source}/{part}.json"
    log_dir = f"{meta}/processing_logs/{source}/{part}"
    log = {"processing_run_id": run_id, "source": source, "date": run_date,
           "data_mode": data_mode, "schema_version": SILVER_SCHEMA_VERSION,
           "spark_application_id": spark.sparkContext.applicationId,
           "started_at": datetime.now(timezone.utc).isoformat(), "steps": []}

    @contextmanager
    def step(name):
        t0 = time.time()
        try:
            yield
            log["steps"].append({"step": name, "status": "ok", "seconds": round(time.time() - t0, 2)})
        except Exception as exc:
            log["steps"].append({"step": name, "status": "failed",
                                 "seconds": round(time.time() - t0, 2), "error": str(exc)[:300]})
            raise

    def finish(status, **extra):
        log.update(status=status, duration_seconds=round(time.time() - started, 2), **extra)
        n = len([x for x in sink.list_names(log_dir) if x.startswith("run_")]) + 1
        log["run_number"] = n
        sink.write_json(f"{log_dir}/run_{n:03d}.json", log)
        return log

    try:
        with step("open_bronze"):
            bronze = open_bronze(source, run_date)
            log.update(input_uri=bronze.uri, input_fingerprint=bronze.fingerprint,
                       input_size_bytes=bronze.size)

        key = [bronze.fingerprint, SILVER_SCHEMA_VERSION, data_mode]
        done, current = sink.read_json(checkpoint), sink.read_json(marker)
        if (not force and done and done["key"] == key and current
                and current.get("processing_run_id") == done.get("processing_run_id")):
            return finish("skipped_unchanged")

        with step("stage_bronze"):
            copied = sink.put_stream(f"{bronze_stage_dir}/data.jsonl", bronze.chunks())
            if copied != bronze.size:  # a cut-off stream must never look like a full day
                raise RuntimeError(f"Bronze copy incomplete: {copied} of {bronze.size} bytes")
            log["input_sha256"] = bronze.sha256

        with step("transform"):
            raw = (spark.read.text(sink.path(f"{bronze_stage_dir}/data.jsonl"))
                   .withColumnRenamed("value", "raw_json")
                   .filter(F.trim("raw_json") != "").cache())
            input_records = raw.count()
            valid, quarantine, duplicates = transform(raw, data_mode)
            valid = (valid.withColumn("bronze_uri", F.lit(bronze.uri))
                     .withColumn("processed_at", F.current_timestamp())
                     .withColumn("processing_run_id", F.lit(run_id))
                     .withColumn("schema_version", F.lit(SILVER_SCHEMA_VERSION))
                     .select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in schema.fields])
                     .cache())
            quarantine = quarantine.select(
                "raw_json", "event_id", F.col("_errors").alias("quarantine_reason"),
                F.lit(bronze.uri).alias("bronze_uri"), F.lit(run_id).alias("processing_run_id"),
                F.current_timestamp().alias("quarantined_at")).cache()
            counts = {"input_records": input_records, "silver_records": valid.count(),
                      "quarantined_records": quarantine.count(), "duplicates_removed": duplicates}
            if input_records != sum(counts[k] for k in list(counts)[1:]):
                raise RuntimeError(f"Row count does not reconcile: {counts}")

        with step("quality_report"):
            reasons = {r["reason"]: r["count"] for r in quarantine.select(
                F.explode("quarantine_reason").alias("reason")).groupBy("reason").count().collect()}
            report = {"processing_run_id": run_id, "source": source, "date": run_date,
                      "data_mode": data_mode, "input_uri": bronze.uri, **counts,
                      "validity_errors_by_reason": reasons}
            if counts["silver_records"]:
                report.update(quality_stats(valid, schema, warnings))
            # Quarantine and report are only STAGED here. They replace the published ones
            # after Silver itself is published, so a failed run cannot overwrite them.
            sink.parquet(quarantine, q_stage)
            if counts["silver_records"] == 0:
                raise RuntimeError("No valid rows; existing Silver partition left untouched")

        with step("write_staging"):
            sink.parquet(valid, staging)

        with step("validate_staging"):
            check = spark.read.parquet(sink.path(staging))
            if check.columns != [f.name for f in schema.fields]:
                raise RuntimeError("Staging columns differ from the Silver schema")
            if check.count() != counts["silver_records"]:
                raise RuntimeError("Staging row count differs from the expected silver_records")

        with step("publish"):
            marker_body = {"status": "success", "source": source, "date": run_date,
                           "processing_run_id": run_id, "schema_version": SILVER_SCHEMA_VERSION,
                           "data_mode": data_mode, "bronze_uri": bronze.uri,
                           "bronze_fingerprint": bronze.fingerprint, **counts,
                           "completed_at": datetime.now(timezone.utc).isoformat()}
            sink.publish(staging, out, backup, marker, marker_body)
            # Silver is live from here on. The steps below are bookkeeping: if one fails
            # the data is still correct and a rerun is safe, so it is recorded, not fatal.
            try:
                sink.publish(q_stage, q_final, q_backup, f"{q_final}/_SUCCESS.json",
                             {"processing_run_id": run_id, "quarantined_records":
                              counts["quarantined_records"]})
                sink.write_json(report_path, report)
                sink.write_json(f"{meta}/schema/{source}_schema.json", schema.jsonValue())
                sink.write_json(checkpoint, {"key": key, "processing_run_id": run_id})
                log["metadata_status"] = "ok"
            except Exception as exc:
                log["metadata_status"] = f"failed: {str(exc)[:200]}"
        return finish("success", **counts)
    except Exception as exc:
        try:
            # Keep this failed run's evidence apart from the last good run's artifacts.
            if report is not None:
                sink.write_json(f"{meta}/quality_reports/{source}/{part}/failed_run_{run_id}.json",
                                {**report, "status": "failed", "error": str(exc)[:300]})
            if sink.exists(q_stage):
                sink.mkdirs(q_failed.rsplit("/", 1)[0])
                sink.rename(q_stage, q_failed)
        except Exception:
            pass
        try:
            finish("failed", error=str(exc)[:500])
        except Exception:
            pass
        raise
    finally:
        for rel in (staging, bronze_stage_dir, q_stage):
            try:
                sink.delete(rel, True)
            except Exception:
                pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=SOURCES, required=True)
    parser.add_argument("--date", required=True, help="UTC date, YYYY-MM-DD")
    parser.add_argument("--force", action="store_true", help="reprocess unchanged input")
    args = parser.parse_args()
    spark = build_spark()
    try:
        print(run_silver(spark, args.source, args.date, args.force))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
