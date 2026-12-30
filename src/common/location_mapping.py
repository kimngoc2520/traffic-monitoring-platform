"""Resolve immutable location and Camera mappings by full source identity."""

from __future__ import annotations

from pathlib import Path

import yaml

from src.common.config import project_root, resolve_config_dir


def _config_dir(config_dir: Path | None = None) -> Path:
    path = config_dir or resolve_config_dir()
    if not path.is_absolute():
        path = project_root() / path
    return path


def _catalog(config_dir: Path) -> list[dict]:
    path = config_dir / "location_mappings.yaml"
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8-sig"))
        mappings = document["mappings"]
    except (OSError, TypeError, KeyError, yaml.YAMLError) as exc:
        raise ValueError(f"Cannot load mapping catalog: {path}") from exc
    if not isinstance(mappings, list) or not mappings:
        raise ValueError("Mapping catalog must contain a non-empty mappings list")
    return mappings


def resolve_mapping(data_mode: str, dataset_id: str, mapping_version: str, config_dir=None) -> dict:
    """Resolve one mapping only when all three source identity fields match."""
    identity = (data_mode, dataset_id, str(mapping_version))
    if any(not isinstance(value, str) or not value.strip() for value in identity):
        raise ValueError(
            "Mapping identity requires non-empty data_mode, dataset_id and mapping_version"
        )

    directory = _config_dir(config_dir)
    matches = [
        entry
        for entry in _catalog(directory)
        if (entry.get("data_mode"), entry.get("dataset_id"), str(entry.get("mapping_version")))
        == identity
    ]
    if len(matches) != 1:
        raise ValueError(f"Unsupported or ambiguous location mapping identity: {identity}")

    name = matches[0].get("config")
    if not isinstance(name, str) or Path(name).name != name:
        raise ValueError("Mapping catalog config must be a filename inside CONFIG_DIR")
    path = directory / name
    try:
        document = yaml.safe_load(path.read_text(encoding="utf-8-sig"))
    except (OSError, yaml.YAMLError) as exc:
        raise ValueError(f"Cannot load location mapping: {path}") from exc
    if not isinstance(document, dict) or str(document.get("mapping_version")) != identity[2]:
        raise ValueError(f"Mapping file version differs from source identity: {path}")
    locations = document.get("locations")
    if not isinstance(locations, list) or len(locations) != 4:
        raise ValueError("A supported mapping must define exactly four locations")
    location_ids = [item.get("location_id") for item in locations if isinstance(item, dict)]
    camera_ids = [item.get("camera_id") for item in locations if isinstance(item, dict)]
    if (
        len(location_ids) != 4
        or any(not isinstance(value, str) or not value for value in location_ids)
        or len(set(location_ids)) != 4
        or any(not isinstance(value, str) or not value for value in camera_ids)
        or len(set(camera_ids)) != 4
    ):
        raise ValueError("A supported mapping must define four distinct locations and Camera IDs")
    return {
        "data_mode": identity[0],
        "dataset_id": identity[1],
        "mapping_version": identity[2],
        "locations": locations,
        "location_ids": location_ids,
        "camera_mapping": dict(zip(location_ids, camera_ids, strict=True)),
    }


def resolve_mapping_for_mode(data_mode: str, config_dir=None) -> dict:
    """Resolve the unique configured source identity for a CLI mode.

    This convenience is for preflight/fingerprinting before Silver rows are read.
    Runtime row validation still matches the complete identity tuple.
    """
    directory = _config_dir(config_dir)
    matches = [entry for entry in _catalog(directory) if entry.get("data_mode") == data_mode]
    identities = {
        (entry.get("data_mode"), entry.get("dataset_id"), str(entry.get("mapping_version")))
        for entry in matches
    }
    if len(identities) != 1:
        raise ValueError(
            f"Mode {data_mode!r} must resolve to exactly one configured mapping identity"
        )
    return resolve_mapping(*next(iter(identities)), config_dir=directory)


def resolve_mapping_from_frames(frames) -> dict:
    """Resolve and validate the single source identity represented by Spark frames."""
    identities = set()
    for frame in frames:
        rows = (
            frame.select("data_mode", "dataset_id", "mapping_version")
            .distinct()
            .limit(2)
            .collect()
        )
        identities.update(
            (row.data_mode, row.dataset_id, str(row.mapping_version)) for row in rows
        )
        if len(identities) > 1:
            raise ValueError(
                "Gold inputs contain multiple data_mode/dataset_id/mapping_version identities"
            )
    if len(identities) != 1:
        raise ValueError("Cannot resolve a mapping from empty or incomplete Silver inputs")
    return resolve_mapping(*next(iter(identities)))


def validate_mapping_frame(frame, source: str, mapping: dict | None = None) -> dict:
    """Fail closed when Silver rows do not belong to a supported location mapping."""
    mapping = mapping or resolve_mapping_from_frames([frame])
    from pyspark.sql import functions as F

    invalid = (
        (F.col("data_mode") != F.lit(mapping["data_mode"]))
        | (F.col("dataset_id") != F.lit(mapping["dataset_id"]))
        | (F.col("mapping_version") != F.lit(mapping["mapping_version"]))
        | ~F.col("location_id").isin(mapping["location_ids"])
    )
    if source == "camera":
        pairs = F.array(
            *[
                F.struct(F.lit(location).alias("location_id"), F.lit(camera).alias("camera_id"))
                for location, camera in mapping["camera_mapping"].items()
            ]
        )
        invalid = invalid | ~F.exists(
            pairs,
            lambda pair: (pair["location_id"] == F.col("location_id"))
            & (pair["camera_id"] == F.col("camera_id")),
        )
    if frame.filter(invalid).limit(1).count():
        raise ValueError(f"{source} Silver contains data outside its resolved location mapping")
    return mapping
