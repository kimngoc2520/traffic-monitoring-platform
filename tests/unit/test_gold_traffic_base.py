from datetime import UTC, date, datetime

import pytest
from pyspark.sql import functions as F

from src.gold.traffic_base import (
    JOIN_KEYS,
    build_grid,
    discover_partition,
    join_sources,
    utc_partition_dates,
    utc_window,
    validate_keys,
)
from src.streaming.common.sink import Sink


def test_utc_day_window_and_adjacent_partitions():
    start, end = utc_window(date(2026, 12, 20), "Asia/Ho_Chi_Minh")
    assert start == datetime(2026, 12, 19, 17, tzinfo=UTC)
    assert end == datetime(2026, 12, 20, 17, tzinfo=UTC)
    assert utc_partition_dates(start, end) == [date(2026, 12, 19), date(2026, 12, 20)]
    assert utc_partition_dates(*utc_window(date(2026, 12, 20), "UTC")) == [date(2026, 12, 20)]
    with pytest.raises(ValueError):
        utc_partition_dates(end, start)


def test_discovery_requires_valid_marker_and_fingerprints_inventory(tmp_path):
    sink = Sink(root=str(tmp_path))
    day = date(2026, 12, 20)
    prefix = "silver/tomtom/date=2026-12-20"
    folder = tmp_path / prefix
    folder.mkdir(parents=True)
    (folder / "part-000.snappy.parquet").write_bytes(b"one")
    with pytest.raises(ValueError, match="marker"):
        discover_partition(sink, "tomtom", day)
    marker = {
        "source": "tomtom",
        "date": str(day),
        "records": 1,
        "batches": 1,
        "images": 0,
        "publishedAt": "2026-12-20T17:00:00Z",
        "bytes": 3,
        "schema_version": "1",
        "processing_run_id": "run",
    }
    sink.write_json(f"{prefix}/_SUCCESS.json", marker)
    first = discover_partition(sink, "tomtom", day)
    assert first["fingerprint"] == discover_partition(sink, "tomtom", day)["fingerprint"]
    (folder / "part-000.snappy.parquet").write_bytes(b"two")
    assert first["fingerprint"] != discover_partition(sink, "tomtom", day)["fingerprint"]
    (folder / "part-000.snappy.parquet").write_bytes(b"longer")
    with pytest.raises(ValueError, match="byte count"):
        discover_partition(sink, "tomtom", day)


def test_exact_full_join_keeps_seconds_missing_weather_and_lineage(spark):
    schema = (
        "data_mode string, dataset_id string, mapping_version string, "
        "location_id string, scheduled_ts timestamp, event_id string"
    )
    t1 = datetime(2026, 12, 19, 17, 0, 18)
    t2 = datetime(2026, 12, 20, 16, 59, 18)
    tomtom = spark.createDataFrame(
        [("sample", "d", "1", "l1", t1, "t1"), ("sample", "d", "1", "l2", t2, "t2")], schema
    )
    weather = spark.createDataFrame(
        [
            ("sample", "d", "1", "l1", t1, "w1"),
            ("sample", "d", "1", "l2", t2.replace(second=0), "w2"),
        ],
        schema,
    )
    joined = join_sources(tomtom, weather)
    rows = {(r.location_id, r.scheduled_ts.second): r for r in joined.collect()}
    assert tuple(JOIN_KEYS) == (
        "data_mode",
        "dataset_id",
        "mapping_version",
        "location_id",
        "scheduled_ts",
    )
    assert rows[("l1", 18)].weather.event_id == "w1"
    assert rows[("l2", 18)].weather is None
    assert rows[("l2", 18)].tomtom.event_id == "t2"
    assert rows[("l1", 18)].scheduled_ts.second == 18
    assert rows[("l2", 0)].tomtom is None
    with pytest.raises(ValueError, match="same Gold time slot"):
        build_grid(joined, date(2026, 12, 20), mapping=("1", ["loc", "l1", "l2", "l3"]))
    duplicates = tomtom.unionByName(tomtom.filter(F.col("location_id") == "l1"))
    with pytest.raises(ValueError, match="duplicate or conflicting"):
        validate_keys(duplicates, "tomtom")
    conflict = tomtom.unionByName(
        tomtom.filter(F.col("location_id") == "l1").withColumn("event_id", F.lit("different"))
    )
    with pytest.raises(ValueError, match="duplicate or conflicting"):
        validate_keys(conflict, "tomtom")


def test_gold_schema_contract():
    from pyspark.sql.types import TimestampNTZType

    from src.gold.schema import PRIMARY_KEY, TRAFFIC_BASE_SCHEMA

    assert len(TRAFFIC_BASE_SCHEMA) == 47
    assert PRIMARY_KEY == ["data_mode", "dataset_id", "mapping_version", "location_id", "time_slot"]
    assert isinstance(TRAFFIC_BASE_SCHEMA["local_ts"].dataType, TimestampNTZType)
    assert not TRAFFIC_BASE_SCHEMA["time_slot"].nullable
    assert TRAFFIC_BASE_SCHEMA["camera_event_id"].nullable


def test_grid_and_transform(spark):
    from src.gold.traffic_base import quality_report, transform

    keys = ("sample", "d", "1", "loc", datetime(2026, 12, 19, 17, 0, 18))
    prefix = (
        "data_mode string, dataset_id string, mapping_version string, "
        "location_id string, scheduled_ts timestamp, event_id string, "
    )
    tomtom = spark.createDataFrame(
        [(*keys, "t1", "FRC1", 20.0, 40.0, 30.0, 15.0, 0.9, 0.5, False)],
        prefix
        + (
            "frc string, current_speed double, free_flow_speed double, "
            "current_travel_time double, free_flow_travel_time double, confidence double, "
            "speed_ratio double, road_closure boolean"
        ),
    )
    weather = spark.createDataFrame(
        [
            (
                *keys,
                "w1",
                datetime(2026, 12, 19, 16, 59),
                datetime(2026, 12, 19, 17, 1),
                28.0,
                80.0,
                1.0,
                1.0,
                5.0,
                900,
                2,
                True,
            )
        ],
        prefix
        + (
            "current_time timestamp, fetched_ts timestamp, temperature_2m double, "
            "relative_humidity_2m double, precipitation double, rain double, "
            "wind_speed_10m double, current_interval int, weather_code int, is_raining boolean"
        ),
    )
    joined = join_sources(tomtom, weather)
    result = transform(
        build_grid(joined, date(2026, 12, 20), mapping=("1", ["loc", "l1", "l2", "l3"])),
        "run",
        datetime(2026, 12, 20),
    )
    rows = result.orderBy("time_slot").collect()
    assert len(rows) == 576
    rows = [r for r in rows if r.location_id == "loc"]
    first, missing = rows[0], rows[1]
    assert first.local_date == date(2026, 12, 20)
    assert first.local_ts == datetime(2026, 12, 20, 0)
    assert first.time_slot == datetime(2026, 12, 19, 17)
    assert first.scheduled_ts.second == 18
    assert (
        first.speed_difference,
        first.travel_time_ratio,
        first.weather_observation_age_seconds,
    ) == (20, 2, 120)
    assert first.camera_missing and first.car_count is None and first.camera_event_id is None
    assert missing.tomtom_missing and missing.weather_missing and missing.scheduled_ts is None
    report = quality_report(
        result,
        date(2026, 12, 20),
        {"tomtom": 1, "weather": 1},
        {"tomtom": 1, "weather": 1},
        collection=(
            datetime(2026, 12, 19, 17, tzinfo=UTC),
            datetime(2026, 12, 19, 17, 10, tzinfo=UTC),
        ),
    )
    assert report["output_records"] == 576
    assert report["matched"] == 1
    assert report["missing_both"] == 575
    assert report["join_coverage"] == 1.0
    assert report["partial_day"] and report["expected_collection_slots"] == 4
    assert report["observed_slots"] == 1 and report["collection_coverage"] == 0.25
    assert (
        next(row for row in report["locations"] if row["location_id"] == "l3")["missing_both"]
        == 144
    )


def test_completed_marker_detects_changed_inputs_and_missing_metadata(tmp_path):
    from src.gold.schema import SCHEMA_VERSION, TRAFFIC_BASE_SCHEMA
    from src.gold.traffic_base import inspect_gold

    sink = Sink(root=str(tmp_path))
    day = date(2026, 12, 20)
    output = "gold/traffic_base/date=2026-12-20"
    folder = tmp_path / output
    folder.mkdir(parents=True)
    (folder / "part-000.snappy.parquet").write_bytes(b"test")
    inventory = sink.inventory(output)
    marker = {
        "date": str(day),
        "schema_version": SCHEMA_VERSION,
        "processing_run_id": "r1",
        "records": 1,
        "source": "traffic_base",
        "publishedAt": "2026-12-20T17:00:00Z",
        "bytes": 4,
        "input_fingerprint": "fp1",
    }
    sink.write_json(f"{output}/_SUCCESS.json", marker)
    assert inspect_gold(sink, day, "fp1")["state"] == "inconsistent"
    sink.write_json(
        "gold/_metadata/schema/traffic_base_schema.json", TRAFFIC_BASE_SCHEMA.jsonValue()
    )
    sink.write_json(
        f"gold/_metadata/quality_reports/traffic_base/date={day}/quality_report.json",
        {"output_records": 1},
    )
    sink.write_json(
        f"gold/_metadata/processing_logs/traffic_base/date={day}/run_r1.json",
        {"input_fingerprint": "fp1", "output_inventory": inventory},
    )
    assert inspect_gold(sink, day, "fp1")["state"] == "complete"
    assert inspect_gold(sink, day, "fp2")["state"] == "changed_input"
    (folder / "part-000.snappy.parquet").write_bytes(b"changed")
    assert inspect_gold(sink, day, "fp1")["state"] == "inconsistent"


def test_publish_marker_last_and_idempotent_with_mocked_spark(tmp_path, monkeypatch):
    import src.gold.traffic_base as gold

    sink = Sink(root=str(tmp_path))
    day = date(2026, 12, 20)
    inventories = [{"files": [{"key": "silver/tomtom/file.parquet"}]}]
    monkeypatch.setattr(gold, "input_fingerprint", lambda _: "stable")
    monkeypatch.setattr(gold, "discover_day", lambda *_: inventories)
    monkeypatch.setattr(gold, "validate_gold", lambda *_: 1)

    class FakeFrame:
        def exceptAll(self, _other):
            return self

        def limit(self, _number):
            return self

        def count(self):
            return 0

    class FakeReader:
        def parquet(self, *_paths):
            return FakeFrame()

    class FakeSpark:
        read = FakeReader()

    def write_parquet(_frame, key):
        folder = tmp_path / key
        folder.mkdir(parents=True)
        (folder / "part-000.snappy.parquet").write_bytes(b"test")

    monkeypatch.setattr(sink, "parquet", write_parquet)
    original_write = sink.write_json

    def verify_marker_is_last(key, obj, **kwargs):
        if key.endswith("_SUCCESS.json"):
            assert sink.head("gold/_metadata/schema/traffic_base_schema.json")
            assert sink.head(
                f"gold/_metadata/quality_reports/traffic_base/date={day}/quality_report.json"
            )
            assert sink.head(f"gold/_metadata/processing_logs/traffic_base/date={day}/run_r1.json")
        return original_write(key, obj, **kwargs)

    monkeypatch.setattr(sink, "write_json", verify_marker_is_last)
    report = {"output_records": 1}
    result = gold.publish(FakeSpark(), sink, day, inventories, FakeFrame(), report, "r1")
    assert result["state"] == "complete"
    assert (
        gold.publish(FakeSpark(), sink, day, inventories, FakeFrame(), report, "r2")["state"]
        == "complete"
    )
    monkeypatch.setattr(gold, "input_fingerprint", lambda _: "changed")
    with pytest.raises(RuntimeError, match="changed_input"):
        gold.publish(FakeSpark(), sink, day, inventories, FakeFrame(), report, "r3")


def test_discovery_compares_object_identity_not_request_metadata(tmp_path, monkeypatch):
    sink = Sink(root=str(tmp_path))
    day = date(2026, 12, 20)
    prefix = f"silver/tomtom/date={day}"
    folder = tmp_path / prefix
    folder.mkdir(parents=True)
    (folder / "part-000.snappy.parquet").write_bytes(b"one")
    sink.write_json(
        f"{prefix}/_SUCCESS.json",
        {
            "source": "tomtom",
            "date": str(day),
            "records": 1,
            "batches": 1,
            "images": 0,
            "publishedAt": "2026-12-20T17:00:00Z",
            "bytes": 3,
            "schema_version": "1",
            "processing_run_id": "run",
        },
    )
    original_head = sink.head
    calls = 0
    changed = False

    def response_with_request_id(key):
        nonlocal calls
        result = original_head(key)
        if result is not None and key.endswith("_SUCCESS.json"):
            calls += 1
            result["ResponseMetadata"] = {"RequestId": str(calls)}
            if changed and calls >= 3:
                result["ETag"] = "different"
        return result

    monkeypatch.setattr(sink, "head", response_with_request_id)
    assert discover_partition(sink, "tomtom", day)["marker"]["records"] == 1
    calls = 0
    changed = True
    with pytest.raises(RuntimeError, match="marker changed"):
        discover_partition(sink, "tomtom", day)


def test_configured_locations_resolves_relative_to_project_root(monkeypatch, tmp_path):
    from src.common.config import project_root
    from src.gold.traffic_base import configured_locations

    monkeypatch.chdir(project_root() / "notebooks")
    monkeypatch.setenv("CONFIG_DIR", "configs")
    version, locations = configured_locations()
    assert version == "1"
    assert len(locations) == 4

    (tmp_path / "locations.yaml").write_text(
        'mapping_version: "test"\nlocations:\n'
        "  - location_id: a\n  - location_id: b\n  - location_id: c\n  - location_id: d\n"
    )
    monkeypatch.setenv("CONFIG_DIR", str(tmp_path))
    assert configured_locations() == ("test", ["a", "b", "c", "d"])


def test_partial_collection_partition_discovery_and_slot_counts(monkeypatch):
    import src.gold.traffic_base as gold

    monkeypatch.delenv("GOLD_COLLECTION_START_UTC", raising=False)
    monkeypatch.delenv("GOLD_COLLECTION_END_UTC", raising=False)
    collection = gold.collection_window("sample")
    for day, expected in [
        (date(2026, 12, 13), 408),
        (date(2026, 12, 14), 576),
        (date(2026, 12, 23), 168),
    ]:
        start, end = gold.collection_intersection(day, collection)
        assert int((end - start).total_seconds() / 600) * 4 == expected
    seen = []

    def discover(_sink, source, day):
        seen.append((source, day))
        return {"source": source, "day": day}

    monkeypatch.setattr(gold, "discover_partition", discover)
    gold.discover_day(None, date(2026, 12, 13), collection)
    assert seen == [(s, date(2026, 12, 13)) for s in ("tomtom", "weather")]
    seen.clear()
    gold.discover_day(None, date(2026, 12, 14), collection)
    assert len(seen) == 4

    def missing(_sink, source, day):
        raise ValueError(f"missing {source} {day}")

    monkeypatch.setattr(gold, "discover_partition", missing)
    with pytest.raises(ValueError, match="missing"):
        gold.discover_day(None, date(2026, 12, 14), collection)
    with pytest.raises(ValueError, match="No collection"):
        gold.collection_intersection(date(2026, 12, 12), collection)
    with pytest.raises(ValueError, match="Configure both"):
        gold.collection_window("real")


def test_collection_fingerprint_preserves_existing_full_day(monkeypatch):
    import src.gold.traffic_base as gold

    monkeypatch.delenv("GOLD_COLLECTION_START_UTC", raising=False)
    monkeypatch.delenv("GOLD_COLLECTION_END_UTC", raising=False)
    inventory = [{"source": "tomtom", "date": "2026-12-13", "fingerprint": "abc"}]
    collection = gold.collection_window("sample")
    old = gold.input_fingerprint(inventory)
    assert gold.input_fingerprint(inventory, date(2026, 12, 14), collection) == old
    assert gold.input_fingerprint(inventory, date(2026, 12, 13), collection) != old
