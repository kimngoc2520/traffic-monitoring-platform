"""Bronze -> Kafka producer shared by the CLI and notebook (no collector changes)."""

import json
import time
from collections import Counter, deque

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

from src.streaming.common.keys import EVENT_ID


def ensure_topic(bootstrap, topic, partitions=1, replication=1):
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=30000)
    try:
        try:
            admin.create_topics([NewTopic(topic, partitions, replication)])
        except TopicAlreadyExistsError:
            pass
        info = admin.describe_topics([topic])[0]
        actual = info["partitions"]
        if len(actual) != partitions or any(len(p["replicas"]) != replication for p in actual):
            raise RuntimeError(
                "Existing topic configuration differs; refusing automatic repartition"
            )
        cluster = admin.describe_cluster()
        return {
            "partitions": len(actual),
            "replication_factor": replication,
            "cluster_id": cluster.get("cluster_id"),
            "broker_count": len(cluster.get("brokers", [])),
        }
    finally:
        admin.close()


def offsets(bootstrap, topic):
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False)
    try:
        parts = sorted(consumer.partitions_for_topic(topic) or [])
        if not parts:
            raise RuntimeError("Kafka topic has no partitions")
        return {
            str(tp.partition): offset
            for tp, offset in consumer.end_offsets(
                [TopicPartition(topic, p) for p in parts]
            ).items()
        }
    finally:
        consumer.close()


def produce_bronze(bronze, bootstrap, topic):
    """Wait for every broker acknowledgement; original envelope bytes are preserved.

    On interrupted production a retry sends again to the same topic. Global event_id
    deduplication happens AFTER every micro-batch has been durably captured.
    """
    producer = KafkaProducer(
        bootstrap_servers=bootstrap, acks="all", retries=3, max_in_flight_requests_per_connection=1
    )
    pending, distribution = deque(), Counter()
    records, read_seconds, started = 0, 0.0, time.perf_counter()

    def acknowledge():
        ack = pending.popleft().get(timeout=120)
        distribution[str(ack.partition)] += 1

    try:
        lines = iter(bronze.lines())
        while True:
            t0 = time.perf_counter()
            try:
                line = next(lines)
            except StopIteration:
                break
            read_seconds += time.perf_counter() - t0
            observation = json.loads(line)
            event_id = observation.get("metadata", {}).get(EVENT_ID)
            if not isinstance(event_id, str) or not event_id.strip():
                raise ValueError("Observation missing event_id: not sent to Kafka")
            pending.append(producer.send(topic, key=event_id.encode("utf-8"), value=line))
            records += 1
            if len(pending) >= 100:
                acknowledge()
        while pending:
            acknowledge()
        producer.flush(timeout=120)
    finally:
        producer.close(timeout=30)
    return {
        "bronze_records": records,
        "input_sha256": bronze.sha256,
        "r2_read_seconds": read_seconds,
        "produce_wall_seconds": time.perf_counter() - started,
        "acknowledged_records": sum(distribution.values()),
        "partition_distribution": dict(distribution),
    }


def cluster_info(bootstrap):
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        return admin.describe_cluster()
    finally:
        admin.close()
