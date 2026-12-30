
from pathlib import Path
import json
import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.common.config import load_runtime_env
from src.storage.r2_client import create_r2_client
from src.storage.r2_storage import upload_bytes


def main():
    root = Path(r"..\sample_raw_generated")
    runtime = load_runtime_env()

    if runtime.dataset_env != "sample":
        raise RuntimeError("Blocked: DATASET_ENV is not sample.")

    if runtime.raw_bucket_name != "sample-raw":
        raise RuntimeError("Blocked: bucket is not sample-raw.")

    client = create_r2_client()

    for source, extension in [
        ("tomtom", ".json"),
        ("weather", ".json"),
        ("camera", ".jpg"),
    ]:
        candidates = sorted((root / source).rglob(f"*{extension}"))

        path = next(
            p for p in candidates
            if not p.name.endswith(".meta.json")
        )

        key = path.relative_to(root).as_posix()
        metadata_path = path.with_suffix(".meta.json")

        metadata_document = json.loads(
            metadata_path.read_text(encoding="utf-8")
        )

        contract = json.dumps(
            metadata_document,
            ensure_ascii=False,
            separators=(",", ":"),
        )

        content_type = (
            "image/jpeg" if extension == ".jpg"
            else "application/json"
        )

        upload_bytes(
            client,
            runtime.raw_bucket_name,
            key,
            path.read_bytes(),
            content_type,
            metadata={"contract": contract},
        )

        response = client.head_object(
            Bucket=runtime.raw_bucket_name,
            Key=key,
        )

        actual = response.get("Metadata", {}).get("contract")

        if actual != contract:
            raise RuntimeError(f"Metadata verification failed: {key}")

        print(f"PASS: {source}")
        print(f"  Key: {key}")
        print(f"  Contract size: {len(contract.encode('utf-8'))} bytes")

    print("\nAll 3 test objects uploaded and verified.")


if __name__ == "__main__":
    main()

