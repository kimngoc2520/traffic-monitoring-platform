"""Bronze R2 -> Kafka -> Spark Structured Streaming -> validated R2 Silver.

CLI defaults to discovery/dry-run. No Kafka or checkpoint writes in dry-run.
"""

import argparse
import ast
import hashlib
import json
import os
import platform
import re
import time
import uuid
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import date, timedelta
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.streaming.bronze import cluster_info, ensure_topic, offsets, produce_bronze
from src.streaming.common.bronze_reader import (
    BronzeNotReady,
    bucket_name,
    discover_bronze,
    open_bronze,
    r2_client,
)
from src.streaming.common.keys import JOIN_KEY_PARTS, SOURCE_KEY_PARTS
from src.streaming.common.quality import coverage_stats, quality_stats, validate_output
from src.streaming.common.sink import Sink, utc_now
from src.streaming.kafka_source import capture_kafka
from src.streaming.processors import camera_processor, tomtom_processor, weather_processor
from src.streaming.schema.camera_schema import CAMERA_SILVER_SCHEMA
from src.streaming.schema.tomtom_schema import TOMTOM_SILVER_SCHEMA
from src.streaming.schema.weather_schema import WEATHER_SILVER_SCHEMA

SILVER_SCHEMA_VERSION = "1.0"
PROCESSING_VERSION = "2.0"
SOURCES = {
    "tomtom": (tomtom_processor.transform_tomtom, TOMTOM_SILVER_SCHEMA, tomtom_processor.WARNINGS),
    "weather": (
        weather_processor.transform_weather,
        WEATHER_SILVER_SCHEMA,
        weather_processor.WARNINGS,
    ),
    "camera": (
        camera_processor.transform_camera,
        CAMERA_SILVER_SCHEMA,
        camera_processor.WARNINGS,
    ),
}
# "all" leaves camera out: it needs the vision dependencies (run --source camera).
DEFAULT_SOURCES = ["tomtom", "weather"]


def table_path(source, run_date):
    name = "camera/metadata" if source == "camera" else source
    return f"silver/{name}/date={run_date}"


def detections_path(out):
    if out.endswith("/published"):
        return f"{out}_detections"
    return out.replace("camera/metadata", "camera/detections")


@dataclass
class PipelineConfig:
    env: str = "sample"
    bootstrap: str = "localhost:29092"
    kafka_partitions: int = 1
    replication: int = 1
    spark_master: str = "local[2]"
    shuffle_partitions: int = 2
    max_offsets: int | None = None
    output_files: int = 1

    @classmethod
    def from_env(cls, env=None):
        config = cls(
            env=env or os.getenv("DATASET_ENV", "sample"),
            bootstrap=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
            kafka_partitions=int(os.getenv("KAFKA_NUM_PARTITIONS", "1")),
            replication=int(os.getenv("KAFKA_REPLICATION_FACTOR", "1")),
            spark_master=os.getenv("SPARK_MASTER", "local[2]"),
            shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "2")),
            max_offsets=int(os.environ["MAX_OFFSETS_PER_TRIGGER"])
            if os.getenv("MAX_OFFSETS_PER_TRIGGER")
            else None,
            output_files=int(os.getenv("SILVER_OUTPUT_FILES", "1")),
        )
        if (
            config.env not in {"sample", "real"}
            or min(
                config.kafka_partitions,
                config.replication,
                config.shuffle_partitions,
                config.output_files,
            )
            < 1
        ):
            raise ValueError("Invalid pipeline configuration")
        if (
            os.getenv("KAFKA_PARTITION_KEY", "event_id") != "event_id"
            or os.getenv("SPARK_TRIGGER", "availableNow") != "availableNow"
        ):
            raise ValueError("Only event_id partition key and availableNow trigger are supported")
        if config.max_offsets is not None and config.max_offsets < 1:
            raise ValueError("MAX_OFFSETS_PER_TRIGGER must be positive")
        return config


def build_spark(config=None):
    config = config or PipelineConfig.from_env()
    started = time.perf_counter()
    if config.spark_master.startswith("local"):
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    builder = (
        SparkSession.builder.master(config.spark_master)
        .appName("traffic-silver")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(config.shuffle_partitions))
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", "4040")
    )
    if config.spark_master.startswith("local") and os.getenv("SPARK_LOCAL_IP") == "0.0.0.0":
        # Spark 3.5 also uses SPARK_LOCAL_IP for the UI listener. Docker exposes
        # that listener while local driver/executor RPC stays on loopback.
        builder = builder.config("spark.driver.host", "127.0.0.1").config(
            "spark.driver.bindAddress", "127.0.0.1"
        )
    # SPARK_CONNECTOR_JARS is an optional comma-separated preinstalled JAR list.
    # Docker preloads these; WSL can use Maven on first start.
    jars = os.getenv("SPARK_CONNECTOR_JARS")
    if jars:
        if Path(jars).is_dir():
            jars = ",".join(str(p) for p in sorted(Path(jars).glob("*.jar")))
        builder = builder.config("spark.jars", jars)
    else:
        builder = builder.config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4",
        )
    if not os.getenv("SILVER_ROOT"):
        for key, value in {
            "endpoint": os.environ["R2_ENDPOINT_URL"],
            "access.key": os.environ["R2_ACCESS_KEY_ID"],
            "secret.key": os.environ["R2_SECRET_ACCESS_KEY"],
            "path.style.access": "true",
            "endpoint.region": "auto",
        }.items():
            builder = builder.config(f"spark.hadoop.fs.s3a.{key}", value)
    spark = builder.getOrCreate()
    spark._silver_startup_seconds = time.perf_counter() - started
    return spark


def make_sink(config, spark=None, client=None):
    return Sink(spark, root=os.getenv("SILVER_ROOT"), client=client, bucket=bucket_name(config.env))


def query_identity(source, run_date, fingerprint, config, test_id=None):
    if source not in SOURCES:
        raise ValueError("No processor registered for source")
    date.fromisoformat(run_date)
    if test_id and (config.env != "sample" or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", test_id)):
        raise ValueError("Test IDs must be safe names in the sample environment")
    identity_config = asdict(config)
    # Host localhost and Docker kafka are aliases for the same configured broker.
    # Network routing must not prevent a container from resuming a WSL workload.
    identity_config.pop("bootstrap")
    identity = [fingerprint, PROCESSING_VERSION, SILVER_SCHEMA_VERSION, identity_config]
    if source == "camera":
        identity.append(camera_processor.model_settings())
    key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:20]
    parent = f"silver/_metadata/processing_logs/checkpoints/{source}"
    if test_id:
        parent += f"/tests/{test_id}"
    parent += f"/date={run_date}"
    base = f"{parent}/{key}"
    out = f"{base}/published" if test_id else table_path(source, run_date)
    topic_prefix = "test-" + test_id if test_id else config.env
    topic = f"traffic-{topic_prefix}-{source}-{run_date.replace('-', '')}-{key}"
    return base, out, f"{parent}/lock.json", topic


def inspect_partition(sink, source, run_date, bronze, out=None):
    out = out or table_path(source, run_date)
    files, marker = sink.inventory(out), sink.read_json(f"{out}/_SUCCESS.json")
    if marker:
        if not files:
            return {"state": "inconsistent", "reason": "marker_without_parquet"}
        run = marker.get("processing_run_id")
        log_dir = (
            f"{out.rsplit(chr(47), 1)[0]}/logs"
            if out.endswith("/published")
            else f"silver/_metadata/processing_logs/{source}/date={run_date}"
        )
        logs = f"{log_dir}/run_{run}"
        log = sink.read_json(logs + "_verification.json") or sink.read_json(logs + ".json")
        if not log or not log.get("input_fingerprint"):
            return {"state": "inconsistent", "reason": "missing_fingerprint_log"}
        if log["input_fingerprint"] != bronze.fingerprint:
            return {
                "state": "changed_input",
                "reason": "Bronze fingerprint changed; refusing overwrite",
            }
        if (
            marker.get("source") != source
            or marker.get("date") != run_date
            or marker.get("schema_version") != SILVER_SCHEMA_VERSION
        ):
            return {"state": "inconsistent", "reason": "marker_identity_mismatch"}
        if files != log.get("output_files") or sum(x["bytes"] for x in files) != marker.get(
            "bytes"
        ):
            return {"state": "inconsistent", "reason": "output_inventory_mismatch"}
        if source == "camera" and sink.inventory(detections_path(out)) != log.get(
            "detection_files"
        ):
            return {"state": "inconsistent", "reason": "detections_inventory_mismatch"}
        report_key = (
            f"{out.rsplit(chr(47), 1)[0]}/quality_report.json"
            if out.endswith("/published")
            else f"silver/_metadata/quality_reports/{source}/date={run_date}/quality_report.json"
        )
        report = sink.read_json(report_key)
        if not report or report.get("output_records") != marker.get("records"):
            return {"state": "inconsistent", "reason": "missing_or_inconsistent_quality_report"}
        if (
            sink.read_json(f"silver/_metadata/schema/{source}_schema.json")
            != SOURCES[source][1].jsonValue()
        ):
            return {"state": "inconsistent", "reason": "missing_or_different_schema"}
        return {"state": "complete", "marker": marker}
    if sink.head(f"{out}/_SUCCESS"):
        return {"state": "legacy" if files else "inconsistent", "reason": "legacy_marker"}
    return {"state": "incomplete" if files else "empty"}


def prepare_day(
    raw,
    source,
    run_date,
    mode,
    bronze_uri,
    run_id,
    processed_at,
    locations,
    interval=600,
    extras=None,
):
    """The one shared transformation entrypoint used by CLI, tests and notebook."""
    transform, schema, warnings = SOURCES[source]
    valid, invalid, duplicates = transform(raw, mode)
    wrong_day = valid.filter(F.to_date("scheduled_ts") != F.lit(run_date).cast("date")).withColumn(
        "_errors", F.array(F.lit("WRONG_UTC_DATE"))
    )
    valid = valid.filter(F.to_date("scheduled_ts") == F.lit(run_date).cast("date"))
    invalid = invalid.unionByName(wrong_day)
    from pyspark.sql import Window

    key_parts = SOURCE_KEY_PARTS.get(source, JOIN_KEY_PARTS)
    keyed = valid.withColumn("_key_count", F.count("*").over(Window.partitionBy(*key_parts)))
    bad_keys = (
        keyed.filter("_key_count > 1")
        .drop("_key_count")
        .withColumn("_errors", F.array(F.lit("COMPOSITE_KEY_CONFLICT")))
    )
    valid = keyed.filter("_key_count = 1").drop("_key_count")
    invalid = invalid.unionByName(bad_keys).select("raw_json", "event_id", "_errors")
    enriched = None
    if source == "camera":
        valid, image_failures = camera_processor.enrich_camera(valid)
        enriched = valid
        invalid = invalid.unionByName(image_failures.select("raw_json", "event_id", "_errors"))
    invalid = invalid.withColumnRenamed("_errors", "quarantine_reason").cache()
    valid = (
        valid.withColumn("bronze_uri", F.lit(bronze_uri))
        .withColumn("processed_at", F.lit(processed_at).cast("timestamp"))
        .withColumn("processing_run_id", F.lit(run_id))
        .withColumn("schema_version", F.lit(SILVER_SCHEMA_VERSION))
        .select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in schema])
        .cache()
    )
    n, good, bad = raw.count(), valid.count(), invalid.count()
    if n != good + bad + duplicates:
        raise RuntimeError("Input/valid/quarantine/duplicate counts do not reconcile")
    reasons = {
        r.reason: r["count"]
        for r in invalid.select(F.explode("quarantine_reason").alias("reason"))
        .groupBy("reason")
        .count()
        .collect()
    }
    report = {
        "input_records": n,
        "valid_records": good,
        "invalid_records": bad,
        "duplicate_records": duplicates,
        "output_records": good,
        "validity_errors_by_reason": reasons,
        "coverage": coverage_stats(valid, locations, interval),
        **quality_stats(valid, schema, warnings),
    }
    if enriched is not None and extras is not None:
        extras["detections"] = camera_processor.detections_table(
            valid, enriched, run_id, processed_at
        )
    return valid, invalid, report


def location_config(data_mode=None, dataset_id=None, mapping_version=None):
    """Resolve the four location IDs for this source mode and polling interval."""
    import yaml

    from src.common.location_mapping import resolve_mapping, resolve_mapping_for_mode

    root = Path(__file__).resolve().parents[2]
    config_dir = Path(os.getenv("CONFIG_DIR", str(root / "configs")))
    if data_mode is None and dataset_id is None and mapping_version is None:
        mapping = resolve_mapping_for_mode("sample", config_dir)
    elif data_mode is not None and dataset_id is None and mapping_version is None:
        mapping = resolve_mapping_for_mode(data_mode, config_dir)
    elif data_mode is not None and dataset_id is not None and mapping_version is not None:
        mapping = resolve_mapping(data_mode, dataset_id, mapping_version, config_dir)
    else:
        raise ValueError("Supply all mapping identity fields or none")
    with (config_dir / "app.yaml").open(encoding="utf-8-sig") as stream:
        interval = yaml.safe_load(stream)["app"]["polling_interval_seconds"]
    return mapping["location_ids"], interval

def legacy_batches(evidence_path, source, run_id, records):
    """Read actual Phase 1 query progress; never infer historic batch count from files."""
    if not evidence_path:
        raise RuntimeError(
            "Legacy migration requires --legacy-evidence containing actual query progress"
        )
    for line in Path(evidence_path).read_text().splitlines():
        token = f"{source} stream finished "
        if token not in line:
            continue
        value = ast.literal_eval(line.split(token, 1)[1])
        if (
            value.get("batchId") == 0
            and value.get("numInputRows") == records
            and any(run_id in entry.get("description", "") for entry in value.get("sources", []))
        ):
            return 1  # Evidence proves single nonempty batch 0 consumed the whole day.
    raise RuntimeError("Cannot verify original legacy batch count from supplied evidence")


def run_silver(
    spark,
    source,
    run_date,
    *,
    config=None,
    write=False,
    client=None,
    test_id=None,
    failure_point=None,
    legacy_evidence=None,
    recover_lock_owner=None,
):
    config = config or PipelineConfig.from_env()
    if failure_point and not test_id:
        raise ValueError("Failure injection requires an isolated test_id")
    client = client or r2_client()
    sink = make_sink(config, spark, client)
    started = time.perf_counter()
    bronze = open_bronze(source, run_date, client, sink.bucket)
    base, out, lock_key, topic = query_identity(
        source, run_date, bronze.fingerprint, config, test_id
    )
    current = inspect_partition(sink, source, run_date, bronze, out)
    if current["state"] in {"changed_input", "inconsistent"}:
        raise RuntimeError(json.dumps(current))
    if current["state"] == "complete":
        return {
            "source": source,
            "date": run_date,
            "status": "skipped",
            "reason": "verified_unchanged",
            "records": current["marker"]["records"],
        }
    if not write:
        return {
            "source": source,
            "date": run_date,
            "status": "planned",
            "partition_state": current["state"],
            "input_bytes": bronze.size,
            "input_fingerprint": bronze.fingerprint,
        }
    if spark is None:
        raise ValueError("A SparkSession is required for writes")
    attempt = uuid.uuid4().hex
    log_dir = f"silver/_metadata/processing_logs/{source}/date={run_date}"
    if test_id:
        log_dir = f"{base}/logs"

    def inject(point):
        if point == failure_point:
            raise RuntimeError(f"Injected failure: {point}")

    if recover_lock_owner:
        sink.recover_lock(lock_key, recover_lock_owner)
    with sink.lock(lock_key, attempt):
        workload_key = f"{base}/workload.json"
        workload = sink.read_json(workload_key)
        if not workload:
            if current["state"] == "incomplete":
                raise RuntimeError("Unknown Parquet without marker/workload; refusing overwrite")
            workload = {
                "processing_run_id": uuid.uuid4().hex,
                "input_fingerprint": bronze.fingerprint,
                "source": source,
                "date": run_date,
                "env": config.env,
                "created_at": utc_now(),
                "config": asdict(config),
            }
            sink.write_json(workload_key, workload)
        run_id = workload["processing_run_id"]
        metrics = {
            "input_bytes": bronze.size,
            "r2_open_seconds": time.perf_counter() - started,
            "spark_startup_seconds": getattr(spark, "_silver_startup_seconds", None),
            "spark_master_actual": spark.sparkContext.master,
            "spark_default_parallelism": spark.sparkContext.defaultParallelism,
            "spark_shuffle_partitions_actual": int(spark.conf.get("spark.sql.shuffle.partitions")),
            "runtime": {
                "python": platform.python_version(),
                "spark": spark.version,
                "java": spark._jvm.java.lang.System.getProperty("java.version"),
                "hadoop": spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion(),
            },
        }
        try:
            produced = sink.read_json(f"{base}/produced.json")
            if not produced:
                topic_info = ensure_topic(
                    config.bootstrap, topic, config.kafka_partitions, config.replication
                )
                start_key = f"{base}/start_offsets.json"
                starts = sink.read_json(start_key)
                if starts is None:
                    starts = offsets(config.bootstrap, topic)
                    sink.write_json(start_key, starts)
                produced = {
                    "topic_configuration": topic_info,
                    **produce_bronze(bronze, config.bootstrap, topic),
                    "topic": topic,
                    "start_offsets": starts,
                    "end_offsets": offsets(config.bootstrap, topic),
                }
                expected = bronze.marker.get("records")
                if expected is not None and expected != produced["bronze_records"]:
                    raise RuntimeError("Bronze marker records mismatch")
                sink.write_json(f"{base}/produced.json", produced)
            expected_cluster = produced.get("topic_configuration", {}).get("cluster_id")
            if (
                expected_cluster
                and cluster_info(config.bootstrap).get("cluster_id") != expected_cluster
            ):
                raise RuntimeError("Kafka cluster changed for a checkpointed workload")
            metrics.update(produced)
            raw, capture = capture_kafka(
                spark, sink, base, config.bootstrap, produced, config.max_offsets, inject
            )
            metrics.update(capture)
            publication_key = f"{base}/publication.json"
            publication = sink.read_json(publication_key)
            if not publication:
                intent_key = f"{base}/output_intent.json"
                intent = sink.read_json(intent_key)
                if not intent:
                    t0 = time.perf_counter()
                    locations, interval = location_config(config.env)
                    extras = {}
                    valid, invalid, report = prepare_day(
                        raw,
                        source,
                        run_date,
                        config.env,
                        bronze.uri,
                        run_id,
                        workload["created_at"],
                        locations,
                        interval,
                        extras,
                    )
                    if report["valid_records"]:
                        from src.common.location_mapping import (
                            resolve_mapping_from_frames,
                            validate_mapping_frame,
                        )

                        resolved_mapping = resolve_mapping_from_frames([valid])
                        validate_mapping_frame(valid, source, resolved_mapping)
                    metrics["processing_seconds"] = time.perf_counter() - t0
                    report.update(
                        source=source,
                        date=run_date,
                        data_mode=config.env,
                        schema_version=SILVER_SCHEMA_VERSION,
                        input_uri=bronze.uri,
                        processing_run_id=run_id,
                        bronze_records=produced["bronze_records"],
                        input_fingerprint=bronze.fingerprint,
                    )
                    if report["invalid_records"]:
                        sink.parquet(invalid, f"{base}/quarantine/{attempt}")
                    if not report["valid_records"]:
                        raise RuntimeError("No valid observations; see quarantine")
                    staged = f"{base}/output_attempts/{attempt}"
                    t0 = time.perf_counter()
                    sink.parquet(valid, staged, config.output_files)
                    metrics["parquet_write_seconds"] = time.perf_counter() - t0
                    intent = {
                        "files": sink.inventory(staged),
                        "staged": staged,
                        "report": report,
                        "processing_run_id": run_id,
                        "input_fingerprint": bronze.fingerprint,
                        "metrics": metrics,
                    }
                    if source == "camera":
                        det_staged = f"{base}/detection_attempts/{attempt}"
                        sink.parquet(extras["detections"], det_staged, config.output_files)
                        intent["detections"] = {
                            "staged": det_staged,
                            "files": sink.inventory(det_staged),
                        }
                    sink.write_json(intent_key, intent)
                else:
                    metrics.update(intent["metrics"])
                inject("after_stage")
                schema = SOURCES[source][1]
                staged = spark.read.parquet(sink.path(intent["staged"]))
                validate_output(staged, schema, source, run_date, bronze.uri, config.env, run_id)
                if staged.limit(1).count():
                    from src.common.location_mapping import (
                        resolve_mapping_from_frames,
                        validate_mapping_frame,
                    )

                    staged_mapping = resolve_mapping_from_frames([staged])
                    validate_mapping_frame(staged, source, staged_mapping)
                names = {f["key"].rsplit("/", 1)[-1] for f in intent["files"]}
                if (
                    any(f["key"].rsplit("/", 1)[-1] not in names for f in sink.inventory(out))
                    and current["state"] != "legacy"
                ):
                    raise RuntimeError("Unrecognized existing output files")
                if current["state"] == "legacy":
                    existing = spark.read.parquet(sink.path(out))
                    records = validate_output(
                        existing, schema, source, run_date, bronze.uri, config.env
                    )
                    lineage = existing.select("processing_run_id").distinct().collect()
                    if len(lineage) != 1:
                        raise RuntimeError("Legacy output has multiple processing runs")
                    historic_run = lineage[0].processing_run_id
                    historic_log = sink.read_json(f"{log_dir}/run_{historic_run}.json")
                    if (
                        not historic_log
                        or historic_log.get("run_id", historic_log.get("processing_run_id"))
                        != historic_run
                    ):
                        raise RuntimeError("Legacy lineage lacks verifiable processing log")
                    compare = [
                        c
                        for c in schema.fieldNames()
                        if c not in {"processing_run_id", "processed_at"}
                    ]
                    if (
                        existing.select(compare).exceptAll(staged.select(compare)).limit(1).count()
                        or staged.select(compare)
                        .exceptAll(existing.select(compare))
                        .limit(1)
                        .count()
                    ):
                        raise RuntimeError("Legacy output differs from transformed current Bronze")
                    batches = legacy_batches(legacy_evidence, source, historic_run, records)
                    files = sink.inventory(out)
                    log_key = f"{log_dir}/run_{historic_run}_verification.json"
                    output_run = historic_run
                else:
                    files = sink.publish_files(intent["files"], out)
                    inject("after_publish")
                    t0 = time.perf_counter()
                    readback = spark.read.parquet(*[sink.path(f["key"]) for f in files])
                    records = validate_output(
                        readback, schema, source, run_date, bronze.uri, config.env, run_id
                    )
                    metrics["readback_validation_seconds"] = time.perf_counter() - t0
                    batches, output_run = capture["batches"], run_id
                    log_key = f"{log_dir}/run_{run_id}.json"
                metrics.update(
                    output_bytes=sum(f["bytes"] for f in files),
                    end_to_end_seconds=time.perf_counter() - started,
                )
                metrics["throughput_records_per_second"] = records / metrics["end_to_end_seconds"]
                metrics["invalid_rate"] = (
                    intent["report"]["invalid_records"] / intent["report"]["input_records"]
                )
                metrics["duplicate_rate"] = (
                    intent["report"]["duplicate_records"] / intent["report"]["input_records"]
                )
                marker = {
                    "source": source,
                    "date": run_date,
                    "batches": batches,
                    "records": records,
                    "images": 0,
                    "bytes": metrics["output_bytes"],
                    "publishedAt": utc_now(),
                    "processing_run_id": output_run,
                    "schema_version": SILVER_SCHEMA_VERSION,
                }
                detection_files = None
                if source == "camera":
                    marker["images"] = records
                    det_out = detections_path(out)
                    detection_files = sink.publish_files(intent["detections"]["files"], det_out)
                    boxes = spark.read.parquet(*[sink.path(f["key"]) for f in detection_files])
                    expected = (
                        spark.read.parquet(*[sink.path(f["key"]) for f in files])
                        .agg(F.sum("total_vehicles"))
                        .first()[0]
                    )
                    if boxes.count() != expected:
                        raise RuntimeError("Camera detections do not match vehicle counts")
                publication = {
                    "marker": marker,
                    "report": intent["report"],
                    "schema": schema.jsonValue(),
                    "log_key": log_key,
                    "legacy": current["state"] == "legacy",
                    "log": {
                        "source": source,
                        "date": run_date,
                        "data_mode": config.env,
                        "schema_version": SILVER_SCHEMA_VERSION,
                        "processing_run_id": output_run,
                        "verification_run_id": run_id if current["state"] == "legacy" else None,
                        "status": "verified",
                        "input_fingerprint": bronze.fingerprint,
                        "input_uri": bronze.uri,
                        "output_files": files,
                        **({"detection_files": detection_files} if detection_files else {}),
                        "config": asdict(config),
                        "metrics": metrics,
                        "report": intent["report"],
                    },
                }
                sink.write_json(publication_key, publication)
            latest = open_bronze(source, run_date, client, sink.bucket)
            if latest.fingerprint != bronze.fingerprint:
                raise RuntimeError("Bronze changed during processing; refusing marker")
            sink.verify_inventory(publication["log"]["output_files"])
            sink.verify_inventory(publication["log"].get("detection_files", []))
            sink.same_or_create(
                f"silver/_metadata/schema/{source}_schema.json", publication["schema"]
            )
            report_key = (
                f"silver/_metadata/quality_reports/{source}/date={run_date}/quality_report.json"
            )
            if test_id:
                report_key = f"{base}/quality_report.json"
            if not publication["legacy"]:
                sink.same_or_create(report_key, publication["report"])
            elif not sink.head(report_key):
                raise RuntimeError("Legacy quality report missing")
            sink.same_or_create(publication["log_key"], publication["log"])
            inject("before_marker")
            # A recovered publication can wait a long time before reaching here.
            # Record the actual marker publication attempt, not intent creation.
            publication["marker"]["publishedAt"] = utc_now()
            if source == "camera":
                sink.same_or_create(f"{detections_path(out)}/_SUCCESS.json", publication["marker"])
            sink.same_or_create(f"{out}/_SUCCESS.json", publication["marker"])
            inject("after_marker")
            return {
                "source": source,
                "date": run_date,
                "status": "success",
                **publication["marker"],
                "metrics": publication["log"]["metrics"],
            }
        except Exception as exc:
            # Failed evidence never replaces last good report/log. Avoid credentials in messages.
            sink.write_json(
                f"{log_dir}/run_{attempt}.json",
                {
                    "attempt_id": attempt,
                    "processing_run_id": run_id,
                    "status": "failed",
                    "error_type": type(exc).__name__,
                    "input_fingerprint": bronze.fingerprint,
                    "failed_at": utc_now(),
                    "config": asdict(config),
                },
            )
            raise
        finally:
            spark.catalog.clearCache()


def select_days(args, client, bucket, source):
    if args.all_dates:
        return discover_bronze(client, bucket, source)
    if args.date:
        return [date.fromisoformat(args.date).isoformat()]
    if not args.start_date or not args.end_date:
        raise ValueError("Specify --date, both --start-date/--end-date, or --all-dates")
    start, end = date.fromisoformat(args.start_date), date.fromisoformat(args.end_date)
    if end < start:
        raise ValueError("End date precedes start date")
    return [(start + timedelta(days=n)).isoformat() for n in range((end - start).days + 1)]


def main(argv=None):
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=[*SOURCES, "all"], required=True)
    dates = parser.add_mutually_exclusive_group(required=True)
    dates.add_argument("--date")
    dates.add_argument("--start-date")
    dates.add_argument("--all-dates", action="store_true")
    parser.add_argument("--end-date")
    parser.add_argument("--env", choices=["sample", "real"], default="sample")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--write", action="store_true")
    parser.add_argument(
        "--legacy-evidence",
        help="Actual Phase 1 progress log; only required to migrate legacy output",
    )
    parser.add_argument(
        "--recover-lock-owner",
        help="Release a confirmed stopped writer's lock by its exact owner token",
    )
    parser.add_argument(
        "--retries",
        type=int,
        choices=range(4),
        default=0,
        help="Bounded retries per partition (0-3)",
    )
    args = parser.parse_args(argv)
    if args.recover_lock_owner and not args.write:
        parser.error(
            "--recover-lock-owner requires --write and confirmation that the old process stopped"
        )
    if args.end_date and not args.start_date:
        parser.error("--end-date requires --start-date")
    config = PipelineConfig.from_env(args.env)
    os.environ["DATASET_ENV"] = config.env
    client, spark = r2_client(), None
    results = []
    try:
        for source in DEFAULT_SOURCES if args.source == "all" else [args.source]:
            for day in select_days(args, client, bucket_name(config.env), source):
                for retry in range(args.retries + 1):
                    try:
                        plan = run_silver(None, source, day, config=config, client=client)
                        if args.write and plan["status"] == "planned":
                            if spark is None:
                                spark = build_spark(config)
                            result = run_silver(
                                spark,
                                source,
                                day,
                                config=config,
                                client=client,
                                write=True,
                                legacy_evidence=args.legacy_evidence,
                                recover_lock_owner=args.recover_lock_owner if retry == 0 else None,
                            )
                        else:
                            result = plan
                    except BronzeNotReady:
                        result = {
                            "source": source,
                            "date": day,
                            "status": "skipped",
                            "reason": "bronze_not_ready",
                        }
                    except Exception as exc:
                        result = {
                            "source": source,
                            "date": day,
                            "status": "failed",
                            "error_type": type(exc).__name__,
                            "reason": str(exc)
                            if isinstance(exc, (RuntimeError, ValueError))
                            else "See local diagnostics",
                        }
                    if result["status"] != "failed" or retry == args.retries:
                        break
                    time.sleep(min(2**retry, 5))
                results.append(result)
                print(json.dumps(result, default=str), flush=True)
    finally:
        if spark:
            spark.stop()
    print(json.dumps({"summary": dict(Counter(r["status"] for r in results))}), flush=True)
    return 1 if any(r["status"] == "failed" for r in results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
