import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
DAY = "2026-12-20"


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("silver-tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false")
         .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
         .getOrCreate())
    yield s
    s.stop()


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("BRONZE_ROOT", str(tmp_path / "in"))
    monkeypatch.setenv("SILVER_ROOT", str(tmp_path / "out"))
    monkeypatch.setenv("DATA_MODE", "sample")
    return tmp_path


def meta(event_id, source, **over):
    m = dict(schema_version="1", event_id=event_id, dataset_id="d", location_id="l",
             mapping_version="v1", scheduled_ts=f"{DAY}T10:00:00Z", fetched_ts=f"{DAY}T10:00:05Z",
             source=source, data_mode="sample", raw_uri="x", content_type="json", size_bytes=10)
    m.update(over)
    return m


def tomtom(event_id, flow=None, **meta_over):
    flow = {"currentSpeed": 20, "freeFlowSpeed": 40, "currentTravelTime": 30,
            "freeFlowTravelTime": 15, "confidence": 0.9, "roadClosure": False,
            "coordinates": {"coordinate": [{"latitude": 10.7, "longitude": 106.6}]}} if flow is None else flow
    return json.dumps({"metadata": meta(event_id, "tomtom", **meta_over),
                       "content": {"flowSegmentData": flow}})


def weather(event_id, when=f"{DAY}T10:00", offset=0, **cur):
    current = {"time": when, "interval": 900, "temperature_2m": 30, "relative_humidity_2m": 70,
               "precipitation": 0, "rain": 0, "weather_code": 1, "wind_speed_10m": 5}
    current.update(cur)
    current = {k: v for k, v in current.items() if v != "DROP"}
    return json.dumps({"metadata": meta(event_id, "weather"), "content": {
        "latitude": 10.8, "longitude": 106.7, "utc_offset_seconds": offset, "current": current}})


def write_bronze(root, source, lines, day=DAY):
    folder = root / "in" / "bronze" / source / f"date={day}"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "data.jsonl").write_text("\n".join(lines))
    (folder / "_SUCCESS.json").write_text("{}")
