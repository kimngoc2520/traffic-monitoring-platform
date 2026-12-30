"""Camera through the shared run_silver path: real local Spark; Kafka, R2 and YOLO are faked."""

import json

from src.streaming import silver
from src.streaming.processors import camera_processor

DAY = "2026-12-17"


def observation(event_id, camera, second=7, image="ok", location="loc1"):
    meta = {
        "event_id": event_id,
        "schema_version": "1.0",
        "dataset_id": "d",
        "location_id": location,
        "mapping_version": "v1",
        "source": "camera",
        "data_mode": "sample",
        "camera_id": camera,
        "scheduled_ts": f"{DAY}T01:00:{second:02d}Z",
        "fetched_ts": f"{DAY}T01:01:00Z",
        "image_uri": f"r2://sample-traffic/bronze/camera/{image}.jpg",
        "stale_indicator": False,
    }
    return json.dumps({"metadata": meta})


def test_camera_end_to_end(spark, tmp_path, monkeypatch):
    lines = [
        observation("e1", "cam1"),
        observation("e1", "cam1"),  # exact duplicate
        observation("e2", "cam2", location="loc2"),  # distinct mapped location and camera
        observation("e3", "cam3", image="missing"),  # quarantined
    ]
    bronze = tmp_path / "bronze_root/bronze/camera" / f"date={DAY}"
    bronze.mkdir(parents=True)
    (bronze / "data.jsonl").write_text("\n".join(lines) + "\n")
    (bronze / "_SUCCESS.json").write_text(json.dumps({"records": len(lines)}))
    (tmp_path / "locations.yaml").write_text("locations:\n- location_id: loc1\n")
    (tmp_path / "app.yaml").write_text("app:\n  polling_interval_seconds: 600\n")
    (tmp_path / "locations_v1.yaml").write_text(
        "mapping_version: 'v1'\nlocations:\n"
        "  - location_id: loc1\n    camera_id: cam1\n"
        "  - location_id: loc2\n    camera_id: cam2\n"
        "  - location_id: loc3\n    camera_id: cam3\n"
        "  - location_id: loc4\n    camera_id: cam4\n"
    )
    (tmp_path / "location_mappings.yaml").write_text(
        "mappings:\n  - data_mode: sample\n    dataset_id: d\n"
        "    mapping_version: v1\n    config: locations_v1.yaml\n"
    )
    monkeypatch.setenv("BRONZE_ROOT", str(tmp_path / "bronze_root"))
    monkeypatch.setenv("SILVER_ROOT", str(tmp_path / "out"))
    monkeypatch.setenv("CONFIG_DIR", str(tmp_path))

    monkeypatch.setattr(silver, "ensure_topic", lambda *a: {})
    monkeypatch.setattr(silver, "offsets", lambda *a: {"0": 0})
    monkeypatch.setattr(
        silver, "produce_bronze", lambda *a: {"bronze_records": len(list(a[0].lines()))}
    )
    monkeypatch.setattr(
        silver,
        "capture_kafka",
        lambda *a: (spark.createDataFrame([(x,) for x in lines], ["raw_json"]), {"batches": 1}),
    )
    monkeypatch.setattr(
        camera_processor,
        "_image_fetcher",
        lambda: lambda uri: None if "missing" in uri else b"img",
    )
    boxes = [(2, 0.9, 0.0, 0.0, 1.0, 1.0), (3, 0.5, 1.0, 1.0, 2.0, 2.0)]
    monkeypatch.setattr(camera_processor, "_yolo_detector", lambda: lambda data: boxes)

    config = silver.PipelineConfig()
    result = silver.run_silver(spark, "camera", DAY, config=config, write=True, client=object())
    assert result["status"] == "success"
    assert result["records"] == result["images"] == 2

    out = tmp_path / "out/silver/camera"
    meta = spark.read.parquet(str(out / "metadata" / f"date={DAY}"))
    assert meta.columns == silver.CAMERA_SILVER_SCHEMA.fieldNames()
    assert {r.scheduled_ts.second for r in meta.collect()} == {7}
    detections = spark.read.parquet(str(out / "detections" / f"date={DAY}"))
    assert detections.count() == 4
    assert (out / "detections" / f"date={DAY}" / "_SUCCESS.json").exists()
    report = json.loads(
        (
            tmp_path
            / "out/silver/_metadata/quality_reports/camera"
            / f"date={DAY}"
            / "quality_report.json"
        ).read_text()
    )
    assert report["duplicate_records"] == 1
    assert report["validity_errors_by_reason"] == {"IMAGE_NOT_FOUND": 1}

    again = silver.run_silver(spark, "camera", DAY, config=config, write=True, client=object())
    assert again["status"] == "skipped"
