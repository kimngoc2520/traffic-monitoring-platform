"""Bounded availableNow Kafka capture, with replay-safe micro-batch receipts."""

import time
import uuid

from pyspark.sql import functions as F


def kafka_stream(spark, bootstrap, topic, start_offsets, max_offsets=None):
    import json

    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", json.dumps({topic: start_offsets}))
        .option("failOnDataLoss", "true")
    )
    if max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", int(max_offsets))
    return reader.load()


def capture_kafka(spark, sink, base, bootstrap, produced, max_offsets=None, failure=None):
    """Only capture here. Dedup/quality span ALL batches during day finalization.

    A receipt points to one complete immutable attempt. An interrupted attempt
    never gets appended to a subsequent attempt or included by a wildcard read.
    """
    topic, starts, ends = produced["topic"], produced["start_offsets"], produced["end_offsets"]
    stream = kafka_stream(spark, bootstrap, topic, starts, max_offsets)

    def batch_write(batch, batch_id):
        receipt = f"{base}/batches/{batch_id}.json"
        previous = sink.read_json(receipt)
        if previous:
            sink.verify_inventory(previous["files"])
            return
        raw = batch.select(
            F.col("value").cast("string").alias("raw_json"), "topic", "partition", "offset"
        ).cache()
        try:
            n = raw.count()
            if not n:
                return
            ranges = (
                raw.groupBy("partition")
                .agg(
                    F.min("offset").alias("start"),
                    F.max("offset").alias("end"),
                    F.count("*").alias("records"),
                )
                .collect()
            )
            for row in ranges:
                p = str(row.partition)
                if p not in starts or row.start < starts[p] or row.end >= ends[p]:
                    raise RuntimeError("Kafka batch outside frozen workload offsets")
            attempt = f"{base}/batch_data/{batch_id}/{uuid.uuid4().hex}"
            sink.parquet(raw, attempt, max(1, len(ranges)))
            check = spark.read.parquet(sink.path(attempt))
            if check.count() != n:
                raise RuntimeError("Captured Kafka batch row count mismatch")
            if failure:
                failure("after_batch_write")
            sink.write_json(
                receipt,
                {
                    "batch_id": batch_id,
                    "records": n,
                    "spark_input_partitions": raw.rdd.getNumPartitions(),
                    "ranges": [r.asDict() for r in ranges],
                    "path": attempt,
                    "files": sink.inventory(attempt),
                },
            )
            if failure:
                failure("after_batch_receipt")
        finally:
            raw.unpersist()

    t0 = time.perf_counter()
    query = (
        stream.writeStream.foreachBatch(batch_write)
        .option("checkpointLocation", sink.path(f"{base}/spark"))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    receipts = [
        sink.read_json(o["Key"])
        for o in sink.objects(f"{base}/batches/")
        if o["Key"].endswith(".json")
    ]
    receipts.sort(key=lambda r: r["batch_id"])
    expected = sum(ends[p] - starts[p] for p in starts)
    if sum(r["records"] for r in receipts) != expected:
        raise RuntimeError("Incomplete Kafka capture; cannot publish day")
    if not receipts:
        raise RuntimeError("No observations in this workload")
    raw = spark.read.parquet(*[sink.path(r["path"]) for r in receipts])
    if raw.select("topic", "partition", "offset").distinct().count() != expected:
        raise RuntimeError("Kafka offset duplication across receipts")
    seen = {p: starts[p] for p in starts}
    for r in receipts:
        sink.verify_inventory(r["files"])
        for part in r["ranges"]:
            p = str(part["partition"])
            seen[p] = max(seen[p], part["end"] + 1)
    lag = {p: ends[p] - seen[p] for p in ends}
    if any(lag.values()):
        raise RuntimeError(f"Unconsumed workload offsets: {lag}")
    return raw.select("raw_json"), {
        "batches": len(receipts),
        "spark_input_partitions_by_batch": {
            str(r["batch_id"]): r.get("spark_input_partitions") for r in receipts
        },
        "trigger": "availableNow",
        "kafka_records": expected,
        "kafka_offset_lag": lag,
        "capture_seconds": time.perf_counter() - t0,
    }
