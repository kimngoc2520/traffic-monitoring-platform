
"""Helper functions for reading and writing objects in Cloudflare R2."""

from pathlib import Path
from typing import Any


def upload_bytes(
    client: Any,
    bucket_name: str,
    key: str,
    data: bytes,
    content_type: str = "application/octet-stream",
    metadata: dict[str, str] | None = None,
) -> None:
    """Upload bytes to an R2 bucket with optional custom metadata."""

    put_args = {
        "Bucket": bucket_name,
        "Key": key,
        "Body": data,
        "ContentType": content_type,
    }

    if metadata:
        put_args["Metadata"] = metadata

    client.put_object(**put_args)


def download_bytes(
    client: Any,
    bucket_name: str,
    key: str,
) -> bytes:
    """Download bytes from an R2 object."""

    response = client.get_object(
        Bucket=bucket_name,
        Key=key,
    )

    return response["Body"].read()


def upload_file(
    client: Any,
    bucket_name: str,
    key: str,
    local_path: str | Path,
    content_type: str | None = None,
) -> None:
    """Upload a local file to an R2 bucket."""

    extra_args = {}

    if content_type:
        extra_args["ContentType"] = content_type

    client.upload_file(
        str(local_path),
        bucket_name,
        key,
        ExtraArgs=extra_args if extra_args else None,
    )


def download_file(
    client: Any,
    bucket_name: str,
    key: str,
    local_path: str | Path,
) -> None:
    """Download an R2 object to a local file."""

    destination = Path(local_path)
    destination.parent.mkdir(parents=True, exist_ok=True)

    client.download_file(
        bucket_name,
        key,
        str(destination),
    )


def list_objects(
    client: Any,
    bucket_name: str,
    prefix: str = "",
) -> list[dict]:
    """List all objects under a bucket prefix."""

    paginator = client.get_paginator("list_objects_v2")
    objects = []

    for page in paginator.paginate(
        Bucket=bucket_name,
        Prefix=prefix,
    ):
        objects.extend(page.get("Contents", []))

    return objects
