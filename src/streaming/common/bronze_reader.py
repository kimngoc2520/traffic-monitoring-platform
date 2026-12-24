"""Discover completed Bronze days and stream the exact data.jsonl object from R2."""

import hashlib
import json
import os
from datetime import date
from pathlib import Path

from botocore.exceptions import ClientError

from src.storage.r2_client import create_r2_client

CHUNK = 4 * 1024 * 1024
MAX_LINE_BYTES = 16 * 1024 * 1024


class BronzeNotReady(RuntimeError):
    pass


def bucket_name(env=None):
    env = env or os.getenv("DATASET_ENV", "sample")
    if env not in {"sample", "real"}:
        raise ValueError("DATASET_ENV must be sample or real")
    return (
        os.getenv("SAMPLE_DATA_LAKE_BUCKET_NAME", "sample-traffic")
        if env == "sample"
        else os.getenv("DATA_LAKE_BUCKET_NAME", "real-traffic")
    )


def r2_client():
    return create_r2_client()


def discover_bronze(client, bucket, source):
    """Paginator discovery; _checkpoint objects can never become input partitions."""
    days = []
    prefix = f"bronze/{source}/"
    for page in client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix, Delimiter="/"
    ):
        for item in page.get("CommonPrefixes", []):
            value = item["Prefix"][len(prefix) :].strip("/")
            if value.startswith("date="):
                try:
                    day = date.fromisoformat(value[5:]).isoformat()
                except ValueError:
                    continue
                days.append(day)
    return sorted(set(days))


class BronzeObject:
    def __init__(self, uri, fingerprint, size, opener, marker=None):
        self.uri, self.fingerprint, self.size = uri, fingerprint, size
        self._opener, self.sha256, self.marker = opener, None, marker or {}

    def chunks(self):
        digest, total = hashlib.sha256(), 0
        for chunk in self._opener():
            digest.update(chunk)
            total += len(chunk)
            yield chunk
        if total != self.size:
            raise RuntimeError(f"Bronze incomplete: {total} of {self.size} bytes")
        self.sha256 = digest.hexdigest()

    def lines(self):
        pending = b""
        for chunk in self.chunks():
            parts = (pending + chunk).split(b"\n")
            pending = parts.pop()
            for line in parts:
                if len(line) > MAX_LINE_BYTES:
                    raise ValueError("Bronze observation exceeds MAX_LINE_BYTES")
                if line.strip():
                    yield line
            if len(pending) > MAX_LINE_BYTES:
                raise ValueError("Bronze observation exceeds MAX_LINE_BYTES")
        if pending.strip():
            yield pending


def open_bronze(source, run_date, client=None, bucket=None):
    date.fromisoformat(run_date)
    if source not in {"tomtom", "weather", "camera"}:
        raise ValueError("Unknown source")
    prefix = f"bronze/{source}/date={run_date}"
    if os.getenv("BRONZE_ROOT"):  # explicit local fixture mode, no R2 involved
        folder = Path(os.environ["BRONZE_ROOT"]) / prefix
        if not (folder / "_SUCCESS.json").exists():
            raise BronzeNotReady(f"Missing {prefix}/_SUCCESS.json")
        data = folder / "data.jsonl"

        def opener():
            with data.open("rb") as stream:
                while chunk := stream.read(CHUNK):
                    yield chunk

        digest = hashlib.sha256()
        for chunk in opener():
            digest.update(chunk)
        return BronzeObject(
            str(data),
            f"sha256:{digest.hexdigest()}",
            data.stat().st_size,
            opener,
            json.loads((folder / "_SUCCESS.json").read_text()),
        )
    client, bucket = client or r2_client(), bucket or bucket_name()
    try:
        body = client.get_object(Bucket=bucket, Key=f"{prefix}/_SUCCESS.json")["Body"]
        try:
            marker = json.loads(body.read())
        finally:
            body.close()
        if not isinstance(marker, dict) or marker.get("status", "success") != "success":
            raise BronzeNotReady("Bronze marker is not successful")
        for field, expected in (("source", source), ("date", run_date)):
            if marker.get(field, expected) != expected:
                raise BronzeNotReady(f"Bronze marker {field} mismatch")
        head = client.head_object(Bucket=bucket, Key=f"{prefix}/data.jsonl")
    except ClientError as exc:
        if exc.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
            raise BronzeNotReady(f"Missing Bronze data/marker: {prefix}") from exc
        raise

    def opener():
        # Reject concurrent mutation instead of mixing versions of a day.
        body = client.get_object(Bucket=bucket, Key=f"{prefix}/data.jsonl", IfMatch=head["ETag"])[
            "Body"
        ]
        try:
            yield from body.iter_chunks(CHUNK)
        finally:
            body.close()

    return BronzeObject(
        f"r2://{bucket}/{prefix}/data.jsonl",
        f"etag:{head['ETag'].strip(chr(34))}:{head['ContentLength']}",
        head["ContentLength"],
        opener,
        marker,
    )
