"""Readiness, streaming and stable contract tests without Spark/JVM or network."""

import io

import boto3
import pytest
from botocore.response import StreamingBody
from botocore.stub import Stubber

from src.streaming.common.bronze_reader import discover_bronze, open_bronze


def test_bronze_pins_etag_closes_body_and_ignores_checkpoint(monkeypatch):
    monkeypatch.delenv("BRONZE_ROOT", raising=False)
    c = boto3.client(
        "s3", aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1"
    )
    content = b'{"metadata":{"event_id":"a"}}\n'
    body = StreamingBody(io.BytesIO(content), len(content))
    marker = b'{"source":"tomtom","date":"2026-12-14","records":1}'
    with Stubber(c) as stub:
        stub.add_response(
            "get_object",
            {"Body": StreamingBody(io.BytesIO(marker), len(marker))},
            {"Bucket": "sample", "Key": "bronze/tomtom/date=2026-12-14/_SUCCESS.json"},
        )
        stub.add_response(
            "head_object",
            {"ETag": '"abc"', "ContentLength": len(content)},
            {"Bucket": "sample", "Key": "bronze/tomtom/date=2026-12-14/data.jsonl"},
        )
        stub.add_response(
            "get_object",
            {"Body": body},
            {
                "Bucket": "sample",
                "Key": "bronze/tomtom/date=2026-12-14/data.jsonl",
                "IfMatch": '"abc"',
            },
        )
        obj = open_bronze("tomtom", "2026-12-14", c, "sample")
        assert list(obj.lines()) == [content.strip()]
        assert obj.sha256 and obj.fingerprint.startswith("etag:abc:")
        assert body._raw_stream.closed
        stub.assert_no_pending_responses()


def test_discovery_uses_every_page():
    class Pages:
        def paginate(self, **kwargs):
            return [
                {"CommonPrefixes": [{"Prefix": "bronze/tomtom/date=2026-12-14/"}]},
                {
                    "CommonPrefixes": [
                        {"Prefix": "bronze/tomtom/date=2026-12-15/"},
                        {"Prefix": "bronze/tomtom/_checkpoint/"},
                    ]
                },
            ]

    class Client:
        def get_paginator(self, name):
            assert name == "list_objects_v2"
            return Pages()

    assert discover_bronze(Client(), "sample", "tomtom") == ["2026-12-14", "2026-12-15"]


def test_reader_rejects_truncated_object():
    from src.streaming.common.bronze_reader import BronzeObject

    with pytest.raises(RuntimeError, match="incomplete"):
        list(BronzeObject("test", "test", 99, lambda: iter([b"{}"])).lines())


def test_day_lock_and_unknown_output_are_not_replaced(tmp_path):
    from src.streaming.common.sink import Sink

    sink = Sink(root=str(tmp_path))
    with sink.lock("checkpoints/day/lock.json", "owner-a"):
        with pytest.raises(RuntimeError, match="Day lock held"):
            with sink.lock("checkpoints/day/lock.json", "owner-b"):
                raise AssertionError("Two writers acquired lock")
        assert sink.read_json("checkpoints/day/lock.json")["owner"] == "owner-a"
    assert sink.head("checkpoints/day/lock.json") is None
    sink.write_json("checkpoints/day/lock.json", {"owner": "stopped-writer"})
    with pytest.raises(RuntimeError, match="owner changed"):
        sink.recover_lock("checkpoints/day/lock.json", "different-writer")
    assert sink.read_json("checkpoints/day/lock.json")["owner"] == "stopped-writer"
    sink.recover_lock("checkpoints/day/lock.json", "stopped-writer")
    assert sink.head("checkpoints/day/lock.json") is None
    staged = tmp_path / "stage" / "part-000.parquet"
    staged.parent.mkdir()
    staged.write_bytes(b"new-data")
    final = tmp_path / "published" / staged.name
    final.parent.mkdir()
    final.write_bytes(b"old-data")
    with pytest.raises(RuntimeError, match="unknown existing output"):
        sink.publish_files(sink.inventory("stage"), "published")
    assert final.read_bytes() == b"old-data"


@pytest.mark.parametrize("expected_owner", ["stopped", "different-writer"])
def test_operator_recovery_checks_owner_and_deletes_the_read_version(expected_owner):
    from src.streaming.common.sink import Sink

    client = boto3.client(
        "s3", aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1"
    )
    body = StreamingBody(io.BytesIO(b'{"owner":"stopped"}'), len(b'{"owner":"stopped"}'))
    with Stubber(client) as stub:
        stub.add_response(
            "get_object",
            {"Body": body, "ETag": '"checked-version"'},
            {"Bucket": "test", "Key": "test-lock.json"},
        )
        if expected_owner == "stopped":
            stub.add_response(
                "delete_object",
                {},
                {"Bucket": "test", "Key": "test-lock.json", "IfMatch": '"checked-version"'},
            )
            Sink(client=client, bucket="test").recover_lock("test-lock.json", expected_owner)
        else:
            with pytest.raises(RuntimeError, match="owner changed"):
                Sink(client=client, bucket="test").recover_lock("test-lock.json", expected_owner)
        stub.assert_no_pending_responses()
    assert body._raw_stream.closed


def test_operator_recovery_cannot_delete_a_new_owners_lock():
    from botocore.exceptions import ClientError

    from src.streaming.common.sink import Sink

    class ChangingClient:
        owner, etag = "stopped", '"old-version"'

        def head_object(self, **kwargs):
            return {"ETag": self.etag, "ContentLength": 1}

        def get_object(self, **kwargs):
            response = {"Body": io.BytesIO(b'{"owner":"stopped"}'), "ETag": self.etag}
            # Another operator released the stopped lock and a live writer took
            # it while this recovery request was reading the previous owner.
            self.owner, self.etag = "live-writer", '"new-version"'
            return response

        def delete_object(self, **kwargs):
            if kwargs["IfMatch"] != self.etag:
                raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "DeleteObject")
            self.owner = None

    client = ChangingClient()
    sink = Sink(client=client, bucket="test")
    with pytest.raises(ClientError) as raised:
        sink.recover_lock("test-lock.json", "stopped")
    assert raised.value.response["Error"]["Code"] == "PreconditionFailed"
    assert client.owner == "live-writer"
