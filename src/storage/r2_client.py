
"""Cloudflare R2 client using the S3-compatible API."""

import boto3
from botocore.config import Config

from src.common.config import load_runtime_env


def create_r2_client():
    """Create and return a Cloudflare R2 S3 client."""

    runtime = load_runtime_env()

    # Validate required R2 connection settings.
    required_settings = {
        "R2_ENDPOINT_URL": runtime.r2_endpoint_url,
        "R2_ACCESS_KEY_ID": runtime.r2_access_key_id,
        "R2_SECRET_ACCESS_KEY": runtime.r2_secret_access_key,
    }

    missing = [
        name for name, value in required_settings.items()
        if not value
    ]

    if missing:
        raise ValueError(
            f"Missing required R2 settings: {', '.join(missing)}"
        )

    client = boto3.client(
        "s3",
        endpoint_url=runtime.r2_endpoint_url,
        aws_access_key_id=runtime.r2_access_key_id,
        aws_secret_access_key=runtime.r2_secret_access_key,
        region_name="auto",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
        ),
    )

    return client
