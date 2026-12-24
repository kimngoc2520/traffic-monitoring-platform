"""R2 metadata, exclusive day locks and create-only Parquet publication.

No directory rename or replacement of a published partition. Staged files and
receipts stay under the logical query's checkpoint prefix for crash recovery.
"""

import hashlib
import json
import os
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from botocore.exceptions import ClientError


def utc_now():
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Sink:
    def __init__(self, spark=None, root=None, client=None, bucket=None):
        self.spark, self.client, self.bucket = spark, client, bucket
        self.root = (root or f"s3a://{bucket}").rstrip("/")
        self.local = not self.root.startswith("s3a://")

    def path(self, rel):
        return f"{self.root}/{rel}"

    def objects(self, prefix):
        if self.local:
            base = Path(self.path(prefix))
            paths = [base] if base.is_file() else sorted(base.rglob("*")) if base.exists() else []
            return [
                {"Key": str(p.relative_to(self.root)), "Size": p.stat().st_size}
                for p in paths
                if p.is_file() and not p.name.startswith(".")
            ]
        return [
            item
            for page in self.client.get_paginator("list_objects_v2").paginate(
                Bucket=self.bucket, Prefix=prefix
            )
            for item in page.get("Contents", [])
        ]

    def head(self, key):
        if self.local:
            path = Path(self.path(key))
            if not path.is_file():
                return None
            return {
                "ContentLength": path.stat().st_size,
                "ETag": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        try:
            return self.client.head_object(Bucket=self.bucket, Key=key)
        except ClientError as exc:
            if exc.response["Error"]["Code"] in {"404", "NoSuchKey", "NotFound"}:
                return None
            raise

    def read_json(self, key):
        if not self.head(key):
            return None
        if self.local:
            return json.loads(Path(self.path(key)).read_text())
        body = self.client.get_object(Bucket=self.bucket, Key=key)["Body"]
        try:
            return json.loads(body.read())
        finally:
            body.close()

    def write_json(self, key, obj, *, replace=False):
        data = json.dumps(obj, indent=2, default=str, allow_nan=False).encode()
        if self.local:
            path = Path(self.path(key))
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("wb" if replace else "xb") as stream:
                stream.write(data)
        else:
            self.client.put_object(
                Bucket=self.bucket,
                Key=key,
                Body=data,
                ContentType="application/json",
                **({} if replace else {"IfNoneMatch": "*"}),
            )

    def same_or_create(self, key, obj):
        existing = self.read_json(key)
        if existing is not None:
            if existing != obj:
                raise RuntimeError(f"Existing metadata differs: {key}")
        else:
            self.write_json(key, obj)

    @contextmanager
    def lock(self, key, owner):
        """Fail closed after hard kill: stale lock requires explicit owner recovery.

        Never steal a time-expired lock from a slow but still active Spark writer.
        Release only our own lock. Lock objects are not Spark checkpoint files.
        """
        try:
            self.write_json(key, {"owner": owner, "created_at": utc_now()})
        except (ClientError, FileExistsError) as exc:
            if isinstance(exc, ClientError) and exc.response["Error"]["Code"] not in {
                "PreconditionFailed",
                "412",
                "ConditionalRequestConflict",
            }:
                raise
            holder = self.read_json(key) or {}
            raise RuntimeError(
                f"Day lock held at {key}, owner={holder.get('owner')}; "
                "verify writer state before operator recovery"
            ) from exc
        try:
            yield
        finally:
            value = self.read_json(key)
            if value and value.get("owner") == owner:
                if self.local:
                    Path(self.path(key)).unlink()
                else:
                    self.client.delete_object(Bucket=self.bucket, Key=key)

    def recover_lock(self, key, expected_owner):
        """Explicit operator action ONLY after confirming the previous process stopped."""
        if self.local:
            value, etag = self.read_json(key), None
        else:
            # Bind the conditional delete to the SAME object version as the
            # owner check. A later HEAD could belong to a new writer's lock.
            response = self.client.get_object(Bucket=self.bucket, Key=key)
            body = response["Body"]
            try:
                value, etag = json.loads(body.read()), response["ETag"]
            finally:
                body.close()
        if not value or value.get("owner") != expected_owner:
            raise RuntimeError("Lock owner changed or lock absent; refusing recovery")
        if self.local:
            Path(self.path(key)).unlink()
        else:
            self.client.delete_object(Bucket=self.bucket, Key=key, IfMatch=etag)

    def parquet(self, df, key, partitions=1):
        df.coalesce(partitions).write.mode("errorifexists").option("compression", "snappy").parquet(
            self.path(key)
        )

    def data_files(self, prefix):
        return sorted(
            [
                o
                for o in self.objects(prefix.rstrip("/") + "/")
                if "/_temporary/" not in o["Key"]
                and o["Key"].rsplit("/", 1)[-1].startswith("part-")
                and o["Key"].endswith(".parquet")
            ],
            key=lambda o: o["Key"],
        )

    def inventory(self, prefix):
        return [
            {"key": obj["Key"], "bytes": obj["Size"], "etag": self.head(obj["Key"])["ETag"]}
            for obj in self.data_files(prefix)
        ]

    def verify_inventory(self, inventory):
        for item in inventory:
            head = self.head(item["key"])
            if not head or head["ContentLength"] != item["bytes"] or head["ETag"] != item["etag"]:
                raise RuntimeError(f"Object missing or changed: {item['key']}")

    def publish_files(self, inventory, destination):
        """Create-only copies. Already copied identical objects may be recovered.

        The per-object RAM bound is explicit; larger workloads should use smaller
        output files or a reviewed multipart publisher, not silently exceed RAM.
        """
        limit = int(os.getenv("MAX_PUBLISH_FILE_BYTES", str(128 * 1024 * 1024)))
        published = []
        for item in inventory:
            src = item["key"]
            dst = f"{destination}/{src.rsplit('/', 1)[-1]}"
            self.verify_inventory([item])
            if item["bytes"] > limit:
                raise RuntimeError("Parquet exceeds MAX_PUBLISH_FILE_BYTES")
            if self.local:
                data = Path(self.path(src)).read_bytes()
            else:
                body = self.client.get_object(Bucket=self.bucket, Key=src, IfMatch=item["etag"])[
                    "Body"
                ]
                try:
                    data = body.read()
                finally:
                    body.close()
            digest = hashlib.sha256(data).hexdigest()
            head = self.head(dst)
            if head:
                if self.local:
                    identical = Path(self.path(dst)).read_bytes() == data
                else:
                    identical = head.get("Metadata", {}).get("sha256") == digest
                if head["ContentLength"] != len(data) or not identical:
                    raise RuntimeError(f"Refusing unknown existing output: {dst}")
            elif self.local:
                path = Path(self.path(dst))
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("xb") as stream:
                    stream.write(data)
            else:
                self.client.put_object(
                    Bucket=self.bucket,
                    Key=dst,
                    Body=data,
                    IfNoneMatch="*",
                    ContentType="application/octet-stream",
                    Metadata={"sha256": digest},
                )
            published.append({"key": dst, "bytes": item["bytes"], "etag": self.head(dst)["ETag"]})
        return published
