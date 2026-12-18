
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.common.config import load_runtime_env
from src.storage.r2_client import create_r2_client


def main():
    runtime = load_runtime_env()

    # Strict safety guards
    if runtime.dataset_env != "sample":
        raise RuntimeError("STOP: DATASET_ENV is not sample.")

    if runtime.raw_bucket_name != "sample-raw":
        raise RuntimeError("STOP: bucket is not sample-raw.")

    bucket = "sample-raw"
    client = create_r2_client()

    # Collect all object keys before deleting
    paginator = client.get_paginator("list_objects_v2")
    keys = []

    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            keys.append({"Key": obj["Key"]})

    print(f"Bucket: {bucket}")
    print(f"Objects to delete: {len(keys)}")

    if not keys:
        print("Bucket is already empty.")
        return

    confirmation = input(
        'Type DELETE sample-raw to continue: '
    )

    if confirmation != "DELETE sample-raw":
        print("Deletion cancelled.")
        return

    deleted = 0

    # S3 DeleteObjects supports up to 1000 keys per request
    for start in range(0, len(keys), 1000):
        batch = keys[start:start + 1000]

        response = client.delete_objects(
            Bucket=bucket,
            Delete={
                "Objects": batch,
                "Quiet": True,
            },
        )

        errors = response.get("Errors", [])
        if errors:
            raise RuntimeError(
                f"Deletion errors: {errors[:5]}"
            )

        deleted += len(batch)
        print(f"Deleted {deleted}/{len(keys)}")

    print(f"Deletion completed: {deleted} objects.")


if __name__ == "__main__":
    main()
