import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
DAY = "2026-12-20"


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("silver-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


@pytest.fixture
def env(tmp_path, monkeypatch, spark):
    monkeypatch.setenv("BRONZE_ROOT", str(tmp_path / "in"))
    monkeypatch.setenv("SILVER_ROOT", str(tmp_path / "out"))
    monkeypatch.setenv("DATASET_ENV", "sample")
    monkeypatch.setenv("DATA_MODE", "sample")
    # Unit transport adapter. Integration runs exercise the real Kafka source.
    import src.streaming.silver as silver

    monkeypatch.setattr(silver, "r2_client", lambda: object())
    monkeypatch.setattr(silver, "ensure_topic", lambda *args: {})
    monkeypatch.setattr(silver, "offsets", lambda *args: {"0": 0})

    def produce(bronze, *args):
        lines = [line.decode() for line in bronze.lines()]
        return {"bronze_records": len(lines), "input_sha256": bronze.sha256, "_lines": lines}

    def capture(spark, sink, base, bootstrap, produced, max_offsets, failure):
        raw = spark.createDataFrame([(x,) for x in produced["_lines"]], "raw_json string")
        return raw, {
            "batches": 1,
            "kafka_records": len(produced["_lines"]),
            "kafka_offset_lag": {"0": 0},
        }

    monkeypatch.setattr(silver, "produce_bronze", produce)
    monkeypatch.setattr(silver, "capture_kafka", capture)
    return tmp_path


def meta(event_id, source, **over):
    m = dict(
        schema_version="1",
        event_id=event_id,
        dataset_id="hcmc-traffic-v2",
        location_id="loc-01",
        mapping_version="1",
        scheduled_ts=f"{DAY}T10:00:00Z",
        fetched_ts=f"{DAY}T10:00:05Z",
        source=source,
        data_mode="sample",
        raw_uri="x",
        content_type="json",
        size_bytes=10,
    )
    m.update(over)
    return m


def tomtom(event_id, flow=None, **meta_over):
    flow = (
        {
            "currentSpeed": 20,
            "freeFlowSpeed": 40,
            "currentTravelTime": 30,
            "freeFlowTravelTime": 15,
            "confidence": 0.9,
            "roadClosure": False,
            "coordinates": {"coordinate": [{"latitude": 10.7, "longitude": 106.6}]},
        }
        if flow is None
        else flow
    )
    return json.dumps(
        {"metadata": meta(event_id, "tomtom", **meta_over), "content": {"flowSegmentData": flow}}
    )


def weather(
    event_id,
    when=f"{DAY}T10:00",
    offset=0,
    *,
    location_id=None,
    scheduled_ts=None,
    fetched_ts=None,
    **cur,
):
    current = {
        "time": when,
        "interval": 900,
        "temperature_2m": 30,
        "relative_humidity_2m": 70,
        "precipitation": 0,
        "rain": 0,
        "weather_code": 1,
        "wind_speed_10m": 5,
    }
    current.update(cur)
    current = {k: v for k, v in current.items() if v != "DROP"}
    metadata_overrides = {}
    if location_id is not None:
        metadata_overrides["location_id"] = location_id
    if scheduled_ts is not None:
        metadata_overrides["scheduled_ts"] = scheduled_ts
    if fetched_ts is not None:
        metadata_overrides["fetched_ts"] = fetched_ts
    return json.dumps(
        {
            "metadata": meta(event_id, "weather", **metadata_overrides),
            "content": {
                "latitude": 10.8,
                "longitude": 106.7,
                "utc_offset_seconds": offset,
                "current": current,
            },
        }
    )


def write_bronze(root, source, lines, day=DAY):
    folder = root / "in" / "bronze" / source / f"date={day}"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "data.jsonl").write_text("\n".join(lines))
    (folder / "_SUCCESS.json").write_text("{}")
