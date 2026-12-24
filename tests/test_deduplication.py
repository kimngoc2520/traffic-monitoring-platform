"""Kafka identity and broker acknowledgements are part of the data contract."""

import pytest

from src.streaming import bronze as producer
from src.streaming.common.bronze_reader import BronzeObject
from src.streaming.common.keys import EVENT_ID, JOIN_KEY_PARTS


def test_kafka_key_is_event_id_and_acknowledged(monkeypatch):
    sent, acked = [], []

    class Future:
        def get(self, timeout):
            acked.append(True)
            return type("Ack", (), {"partition": 2})()

    class Kafka:
        def __init__(self, **kwargs):
            assert kwargs["acks"] == "all"

        def send(self, topic, key, value):
            sent.append((key, value))
            return Future()

        def flush(self, **kwargs):
            pass

        def close(self, **kwargs):
            pass

    monkeypatch.setattr(producer, "KafkaProducer", Kafka)
    line = '{"metadata":{"event_id":"đường-01","dataset_id":"wrong-key"},"content":{}}'.encode()
    obj = BronzeObject("test", "test", len(line), lambda: iter([line]))
    result = producer.produce_bronze(obj, "unused", "test")
    assert sent == [("đường-01".encode(), line)] and acked == [True]
    assert result["partition_distribution"] == {"2": 1} and result["acknowledged_records"] == 1
    assert EVENT_ID == "event_id" and len(JOIN_KEY_PARTS) == 5


def test_null_event_id_never_sent(monkeypatch):
    class Kafka:
        def __init__(self, **kwargs):
            pass

        def send(self, *args, **kwargs):
            raise AssertionError("Null event_id was sent")

        def close(self, **kwargs):
            pass

    monkeypatch.setattr(producer, "KafkaProducer", Kafka)
    line = b'{"metadata":{"event_id":null}}'
    with pytest.raises(ValueError, match="event_id"):
        producer.produce_bronze(
            BronzeObject("test", "test", len(line), lambda: iter([line])), "unused", "test"
        )


def test_logical_query_is_stable_for_host_container_aliases():
    from dataclasses import replace

    from src.streaming.silver import PipelineConfig, query_identity

    config = PipelineConfig()
    original = query_identity("tomtom", "2026-12-14", "etag:abc:10", config)
    assert original == query_identity(
        "tomtom", "2026-12-14", "etag:abc:10", replace(config, bootstrap="kafka:9092")
    )
    assert original != query_identity("tomtom", "2026-12-14", "etag:def:10", config)
    assert original != query_identity("tomtom", "2026-12-14", "etag:abc:10", config, "isolated")
