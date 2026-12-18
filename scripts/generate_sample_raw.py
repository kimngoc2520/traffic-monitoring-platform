from __future__ import annotations

import argparse
import json
import math
import random
from datetime import date, datetime, time, timedelta, timezone
from io import BytesIO
from pathlib import Path

import yaml
from PIL import Image

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PROJECT_PARENT = PROJECT_ROOT.parent
IMAGE_ROOT = PROJECT_PARENT / "uit_images"

FULL_OUTPUT_ROOT = PROJECT_PARENT / "sample_raw_generated"
PREVIEW_OUTPUT_ROOT = PROJECT_PARENT / "sample_raw_generated_preview"

START_DATE = date(2026, 12, 13)
END_DATE = date(2026, 12, 22)
INTERVAL_MINUTES = 10
WEATHER_INTERVAL_MINUTES = 15
PREVIEW_TIMESTAMPS = 2

DATASET_ID = "hcmc-traffic-v2"
MAPPING_VERSION = "1"
SCHEMA_VERSION = "1.0"
RANDOM_SEED = 20261213

SOURCES = ("tomtom", "camera", "weather")
IMAGE_COUNT_PER_LOCATION = 1440
TOMTOM_COORDINATE_COUNT = 32


def iso_timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(
        timespec="milliseconds"
    ).replace("+00:00", "Z")


def json_bytes(data: dict) -> bytes:
    # Preserve Unicode characters such as the degree symbol in °C.
    return json.dumps(
        data,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")


def load_locations() -> list[dict]:
    path = PROJECT_ROOT / "configs" / "locations.yaml"

    with path.open(encoding="utf-8") as handle:
        document = yaml.safe_load(handle)

    if str(document.get("mapping_version")) != MAPPING_VERSION:
        raise ValueError(
            "mapping_version in configs/locations.yaml must be '1'."
        )

    locations = document.get("locations")
    if not isinstance(locations, list) or len(locations) != 4:
        raise ValueError("Expected exactly four locations.")

    for location in locations:
        required = (
            "location_id",
            "latitude",
            "longitude",
            "camera_id",
        )
        missing = [key for key in required if key not in location]
        if missing:
            raise ValueError(
                f"{location.get('location_id', 'Unknown location')}: "
                f"missing {', '.join(missing)}"
            )

    return locations


def discover_images(location_id: str) -> list[Path]:
    folder = IMAGE_ROOT / location_id
    if not folder.is_dir():
        raise FileNotFoundError(f"Missing image folder: {folder}")

    images = sorted(
        path
        for path in folder.rglob("*")
        if path.is_file()
        and path.suffix.lower() in {".jpg", ".jpeg", ".png"}
    )

    if len(images) < IMAGE_COUNT_PER_LOCATION:
        raise ValueError(
            f"{location_id}: need {IMAGE_COUNT_PER_LOCATION} images, "
            f"found {len(images)}."
        )

    # Select a deterministic subset. Original files are never modified.
    return images[:IMAGE_COUNT_PER_LOCATION]


def make_tomtom(
    location: dict,
    timestamp: datetime,
    rng: random.Random,
) -> dict:
    rush_hour = timestamp.hour in (7, 8, 9, 16, 17, 18, 19)

    free_speed = rng.randint(32, 45)
    current_speed = (
        rng.randint(8, 24) if rush_hour else rng.randint(18, 38)
    )
    current_speed = min(current_speed, free_speed)

    free_time = rng.randint(55, 95)
    current_time = max(
        free_time,
        int(free_time * free_speed / max(current_speed, 1)),
    )

    # Create 32 consecutive synthetic points along one road segment.
    # The path is a gently curved line around the configured location.
    center_lat = location["latitude"] + rng.uniform(-0.0015, 0.0015)
    center_lon = location["longitude"] + rng.uniform(-0.0015, 0.0015)

    direction = rng.uniform(0, 2 * math.pi)
    segment_length = rng.uniform(0.002, 0.004)
    curve_amount = rng.uniform(-0.0003, 0.0003)

    coordinates = []
    for index in range(TOMTOM_COORDINATE_COUNT):
        progress = index / (TOMTOM_COORDINATE_COUNT - 1)
        offset = (progress - 0.5) * segment_length
        curve_offset = curve_amount * 4 * progress * (1 - progress)

        latitude = (
            center_lat
            + offset * math.cos(direction)
            + curve_offset * math.sin(direction)
        )
        longitude = (
            center_lon
            + offset * math.sin(direction)
            - curve_offset * math.cos(direction)
        )

        coordinates.append(
            {
                "latitude": round(latitude, 6),
                "longitude": round(longitude, 6),
            }
        )

    return {
        "flowSegmentData": {
            "frc": rng.choice(["FRC1", "FRC2", "FRC3"]),
            "currentSpeed": current_speed,
            "freeFlowSpeed": free_speed,
            "currentTravelTime": current_time,
            "freeFlowTravelTime": free_time,
            "confidence": round(rng.uniform(0.90, 1.0), 6),
            "roadClosure": rng.random() < 0.001,
            "coordinates": {
                "coordinate": coordinates
            },
            "@version": "4",
        }
    }


def make_weather(
    location: dict,
    timestamp: datetime,
    rng: random.Random,
) -> dict:
    hour = timestamp.hour
    temperature = (
        26.0
        + 5.0 * max(0, 1 - abs(hour - 14) / 8)
        + rng.uniform(-1.0, 1.0)
    )

    rain = (
        round(rng.uniform(0.1, 4.0), 2)
        if rng.random() < 0.12
        else 0.0
    )
    humidity = min(
        98,
        max(
            48,
            int(86 - (temperature - 26) * 3 + rng.randint(-5, 5)),
        ),
    )
    weather_code = (
        0 if rain == 0 else rng.choice([51, 53, 61, 63, 80])
    )

    return {
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "generationtime_ms": 0.18596649169921875,
        "utc_offset_seconds": 0,
        "timezone": "GMT",
        "timezone_abbreviation": "GMT",
        "elevation": 11.0,
        "current_units": {
            "time": "iso8601",
            "interval": "seconds",
            "temperature_2m": "°C",
            "relative_humidity_2m": "%",
            "precipitation": "mm",
            "rain": "mm",
            "weather_code": "wmo code",
            "wind_speed_10m": "km/h",
        },
        "current": {
            "time": timestamp.strftime("%Y-%m-%dT%H:%M"),
            "interval": WEATHER_INTERVAL_MINUTES * 60,
            "temperature_2m": round(temperature, 1),
            "relative_humidity_2m": humidity,
            "precipitation": rain,
            "rain": rain,
            "weather_code": weather_code,
            "wind_speed_10m": round(rng.uniform(3.0, 22.0), 1),
        },
    }


def floor_to_weather_interval(timestamp: datetime) -> datetime:
    """Return the start of the 15-minute UTC weather interval."""
    minute = (
        timestamp.minute // WEATHER_INTERVAL_MINUTES
    ) * WEATHER_INTERVAL_MINUTES
    return timestamp.replace(
        minute=minute,
        second=0,
        microsecond=0,
    )


def make_weather_rng(
    location_id: str,
    weather_timestamp: datetime,
) -> random.Random:
    """Make weather values stable for a location and 15-minute interval."""
    location_seed = sum(ord(char) for char in location_id)
    interval_seed = (
        weather_timestamp.toordinal() * 10000
        + weather_timestamp.hour * 60
        + weather_timestamp.minute
    )
    return random.Random(RANDOM_SEED + interval_seed + location_seed)


def make_camera_bytes(image_path: Path) -> bytes:
    with Image.open(image_path) as image:
        image = image.convert("RGB")
        image = image.resize((512, 288), Image.Resampling.LANCZOS)

        output = BytesIO()
        image.save(
            output,
            format="JPEG",
            quality=80,
            optimize=True,
        )
        return output.getvalue()


def save_object(output_root: Path, key: str, data: bytes) -> None:
    destination = output_root / Path(key)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(data)


def make_metadata(
    source: str,
    location: dict,
    timestamp: datetime,
    key: str,
    payload: bytes,
    event_ts: str | None,
) -> dict:
    scheduled_ts = iso_timestamp(timestamp)
    fetched_ts = iso_timestamp(
        timestamp + timedelta(seconds=1, milliseconds=100)
    )
    raw_uri = f"r2://sample-raw/{key}"

    metadata = {
        "schema_version": SCHEMA_VERSION,
        "event_id": (
            f"{DATASET_ID}:{source}:"
            f"{location['location_id']}:{scheduled_ts}"
        ),
        "dataset_id": DATASET_ID,
        "location_id": location["location_id"],
        "mapping_version": MAPPING_VERSION,
        "scheduled_ts": scheduled_ts,
        "event_ts": event_ts,
        "fetched_ts": fetched_ts,
        "source": source,
        "data_mode": "sample",
        "raw_uri": raw_uri,
        "content_type": (
            "image/jpeg"
            if source == "camera"
            else "application/json; charset=utf-8"
        ),
        "size_bytes": len(payload),
    }

    if source == "camera":
        metadata.update(
            {
                "camera_id": location["camera_id"],
                "image_uri": raw_uri,
                "stale_indicator": "unknown",
            }
        )

    return metadata



def upload_generated_data(output_root: Path, expected_objects: int) -> None:
    """Upload generated objects to the sample R2 bucket."""

    from src.common.config import load_runtime_env
    from src.storage.r2_client import create_r2_client
    from src.storage.r2_storage import upload_bytes

    runtime = load_runtime_env()

    # Safety guards: never upload to production.
    if runtime.dataset_env != "sample":
        raise RuntimeError("Upload blocked: DATASET_ENV is not sample.")

    if runtime.raw_bucket_name != "sample-raw":
        raise RuntimeError(
            "Upload blocked: selected bucket is not sample-raw."
        )

    if not output_root.is_dir():
        raise FileNotFoundError(
            f"Output directory does not exist: {output_root}"
        )

    content_types = {
        ".json": "application/json",
        ".jpg": "image/jpeg",
    }

    files = sorted(
        path for path in output_root.rglob("*") if path.is_file()
    )

    if len(files) != expected_objects:
        raise RuntimeError(
            f"Upload blocked: expected {expected_objects} files, "
            f"found {len(files)}."
        )

    # Prepare and validate every contract before uploading anything.
    contracts = {}
    max_metadata_bytes = 8192

    for path in files:
        relative_key = path.relative_to(output_root).as_posix()

        # Sidecar metadata files and manifests are uploaded normally.
        if path.name.endswith(".meta.json"):
            continue

        if relative_key.startswith("manifests/"):
            continue

        if path.suffix.lower() not in {".json", ".jpg"}:
            raise RuntimeError(
                f"Unsupported file extension: {relative_key}"
            )

        metadata_path = path.with_suffix(".meta.json")

        if not metadata_path.is_file():
            raise FileNotFoundError(
                f"Missing metadata sidecar for {relative_key}: "
                f"{metadata_path}"
            )

        metadata_document = json.loads(
            metadata_path.read_text(encoding="utf-8")
        )

        if not isinstance(metadata_document, dict):
            raise ValueError(
                f"Metadata must be a JSON object: {metadata_path}"
            )

        contract = json.dumps(
            metadata_document,
            ensure_ascii=False,
            separators=(",", ":"),
        )

        # R2 limit includes the custom metadata key and value.
        metadata_size = (
            len("contract".encode("utf-8"))
            + len(contract.encode("utf-8"))
        )

        if metadata_size > max_metadata_bytes:
            raise RuntimeError(
                f"Metadata too large for {relative_key}: "
                f"{metadata_size} bytes "
                f"(limit: {max_metadata_bytes})."
            )

        contracts[relative_key] = {
            "contract": contract,
        }

    print(f"Files validated: {len(files)}")
    print(f"Objects with contract metadata: {len(contracts)}")
    print("Metadata validation passed.")

    client = create_r2_client()
    uploaded = 0

    for path in files:
        key = path.relative_to(output_root).as_posix()
        content_type = content_types[path.suffix.lower()]

        upload_metadata = contracts.get(key)

        upload_bytes(
            client,
            runtime.raw_bucket_name,
            key,
            path.read_bytes(),
            content_type,
            metadata=upload_metadata,
        )

        uploaded += 1

        if uploaded % 100 == 0 or uploaded == expected_objects:
            print(f"Uploaded {uploaded}/{expected_objects}")

    print(
        f"Upload completed: {uploaded} objects "
        f"to {runtime.raw_bucket_name}."
    )


def generate(preview: bool, upload: bool) -> None:
    output_root = (
        PREVIEW_OUTPUT_ROOT if preview else FULL_OUTPUT_ROOT
    )

    if output_root.exists() and any(output_root.iterdir()):
        raise FileExistsError(
            f"Output directory is not empty: {output_root}\n"
            "The script will not overwrite existing files. "
            "Choose another output location or move the old output manually."
        )

    locations = load_locations()
    image_map = {
        location["location_id"]: discover_images(location["location_id"])
        for location in locations
    }

    timestamps_per_day = (
        PREVIEW_TIMESTAMPS
        if preview
        else 24 * 60 // INTERVAL_MINUTES
    )
    total_days = 1 if preview else (END_DATE - START_DATE).days + 1
    total_timestamps = total_days * timestamps_per_day

    expected_payloads = total_timestamps * len(locations) * len(SOURCES)
    expected_metadata = expected_payloads
    expected_manifests = total_timestamps
    expected_objects = (
        expected_payloads + expected_metadata + expected_manifests
    )

    print(f"Mode: {'PREVIEW' if preview else 'FULL'}")
    print(f"Output: {output_root}")
    print(f"Locations: {len(locations)}")
    print(f"Timestamps: {total_timestamps}")
    print(f"Payloads: {expected_payloads}")
    print(f"Metadata: {expected_metadata}")
    print(f"Manifests: {expected_manifests}")
    print(f"Expected total objects: {expected_objects}")
    print(f"Upload requested: {upload}")

    rng = random.Random(RANDOM_SEED)
    payload_count = 0
    metadata_count = 0
    manifest_count = 0

    for timestamp_index in range(total_timestamps):
        day_offset = timestamp_index // timestamps_per_day
        slot_index = timestamp_index % timestamps_per_day
        minute_of_day = slot_index * INTERVAL_MINUTES

        current_day = START_DATE + timedelta(days=day_offset)
        timestamp = datetime.combine(
            current_day,
            time(minute_of_day // 60, minute_of_day % 60),
            tzinfo=timezone.utc,
        )

        manifest_results = []

        for location in locations:
            location_id = location["location_id"]

            # Each location gets a unique image for each 10-minute slot.
            image_index = day_offset * 144 + slot_index
            image_path = image_map[location_id][image_index]

            time_key = timestamp.strftime("%H-%M-%S")
            date_key = current_day.isoformat()

            for source in SOURCES:
                extension = "jpg" if source == "camera" else "json"
                key = (
                    f"{source}/date={date_key}/"
                    f"{location_id}/{time_key}.{extension}"
                )

                if source == "tomtom":
                    payload = json_bytes(
                        make_tomtom(location, timestamp, rng)
                    )
                    event_ts = None
                elif source == "weather":
                    weather_timestamp = floor_to_weather_interval(
                        timestamp
                    )
                    weather_rng = make_weather_rng(
                        location_id,
                        weather_timestamp,
                    )
                    weather = make_weather(
                        location,
                        weather_timestamp,
                        weather_rng,
                    )
                    payload = json_bytes(weather)
                    event_ts = iso_timestamp(weather_timestamp)
                else:
                    payload = make_camera_bytes(image_path)
                    event_ts = None

                save_object(output_root, key, payload)

                metadata = make_metadata(
                    source,
                    location,
                    timestamp,
                    key,
                    payload,
                    event_ts,
                )
                metadata_key = (
                    f"{source}/date={date_key}/"
                    f"{location_id}/{time_key}.meta.json"
                )
                save_object(
                    output_root,
                    metadata_key,
                    json_bytes(metadata),
                )

                payload_count += 1
                metadata_count += 1
                manifest_results.append(
                    {
                        "source": source,
                        "location_id": location_id,
                        "status": "success",
                    }
                )

        manifest = {
            "schema_version": SCHEMA_VERSION,
            "dataset_id": DATASET_ID,
            "scheduled_ts": iso_timestamp(timestamp),
            "generated_ts": iso_timestamp(
                timestamp + timedelta(seconds=7, milliseconds=185)
            ),
            "results": manifest_results,
        }

        manifest_key = (
            f"manifests/{timestamp.strftime('%Y-%m-%dT%H-%M-%SZ')}.json"
        )
        save_object(output_root, manifest_key, json_bytes(manifest))
        manifest_count += 1

        print(
            f"Generated timestamp {timestamp.strftime('%Y-%m-%dT%H:%M:%SZ')}"
        )

    actual_objects = (
        payload_count + metadata_count + manifest_count
    )

    if actual_objects != expected_objects:
        raise RuntimeError(
            f"Object count mismatch: expected {expected_objects}, "
            f"got {actual_objects}."
        )

    print("\nGeneration completed.")
    print(f"Payloads: {payload_count}")
    print(f"Metadata: {metadata_count}")
    print(f"Manifests: {manifest_count}")
    print(f"Total objects: {actual_objects}")

    if upload:
        upload_generated_data(output_root, expected_objects)
    else:
        print("Local-only mode: nothing was uploaded to R2.")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate synthetic traffic sample raw data."
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--preview",
        action="store_true",
        help="Generate only two timestamps (50 objects).",
    )
    mode.add_argument(
        "--full",
        action="store_true",
        help="Generate the complete 10-day dataset.",
    )
    parser.add_argument(
        "--upload",
        action="store_true",
        help="Upload generated files to sample-raw after generation.",
    )

    args = parser.parse_args()

    if args.upload and args.preview:
        parser.error("Preview mode cannot upload to R2.")

    if args.upload and not args.full:
        parser.error("--upload requires --full.")

    # Safe default: running without flags generates preview only.
    preview = not args.full
    generate(preview=preview, upload=args.upload)


if __name__ == "__main__":
    main()
