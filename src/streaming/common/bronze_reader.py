"""Bronze access (Cloudflare R2). The driver never holds the file in memory: it exposes
the object as a stream of chunks, which silver.py copies into a MinIO staging path that
Spark then reads in a distributed way (spark.read.text)."""
import hashlib
import os
from pathlib import Path

CHUNK = 4 * 1024 * 1024


class BronzeNotReady(RuntimeError):
    pass


def r2_client():
    import boto3
    return boto3.client(
        "s3",
        endpoint_url=os.environ["R2_ENDPOINT_URL"],
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        region_name="auto",
    )


class BronzeObject:
    """One Bronze data.jsonl. `fingerprint` is known without downloading (R2 ETag + size),
    so an unchanged day can be skipped for free. `sha256` is filled once chunks() is consumed."""

    def __init__(self, uri, fingerprint, size, opener):
        self.uri, self.fingerprint, self.size = uri, fingerprint, size
        self._opener, self.sha256 = opener, None

    def chunks(self):
        digest = hashlib.sha256()
        for chunk in self._opener():
            digest.update(chunk)
            yield chunk
        self.sha256 = digest.hexdigest()


def open_bronze(source: str, run_date: str, client=None) -> BronzeObject:
    """Require Bronze _SUCCESS.json, then return a handle on data.jsonl."""
    prefix = f"bronze/{source}/date={run_date}"
    local_root = os.environ.get("BRONZE_ROOT")  # local testing only
    if local_root:
        folder = Path(local_root) / prefix
        if not (folder / "_SUCCESS.json").exists():
            raise BronzeNotReady(f"Missing {folder}/_SUCCESS.json")
        data = folder / "data.jsonl"

        def opener():
            with open(data, "rb") as fh:
                while chunk := fh.read(CHUNK):
                    yield chunk

        digest = hashlib.sha256()
        for chunk in opener():
            digest.update(chunk)
        return BronzeObject(str(data), f"sha256:{digest.hexdigest()}", data.stat().st_size, opener)

    client = client or r2_client()
    data_mode = os.environ["DATA_MODE"]

    if data_mode == "sample":
        bucket = os.environ["SAMPLE_DATA_LAKE_BUCKET_NAME"]
    else:
        bucket = os.environ["DATA_LAKE_BUCKET_NAME"]
    
    try:
        client.head_object(Bucket=bucket, Key=f"{prefix}/_SUCCESS.json")
    except Exception as exc:
        raise BronzeNotReady(f"Missing r2://{bucket}/{prefix}/_SUCCESS.json: {exc}") from exc
    head = client.head_object(Bucket=bucket, Key=f"{prefix}/data.jsonl")

    def opener():
        body = client.get_object(Bucket=bucket, Key=f"{prefix}/data.jsonl")["Body"]
        yield from body.iter_chunks(CHUNK)

    fingerprint = f"etag:{head['ETag'].strip(chr(34))}:{head['ContentLength']}"
    return BronzeObject(f"r2://{bucket}/{prefix}/data.jsonl", fingerprint,
                        head["ContentLength"], opener)
