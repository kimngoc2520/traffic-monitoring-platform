from datetime import UTC, date, datetime, timedelta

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
from src.streaming.schema.camera_schema import CAMERA_SILVER_SCHEMA
from src.streaming.schema.tomtom_schema import TOMTOM_SILVER_SCHEMA
from src.streaming.schema.weather_schema import WEATHER_SILVER_SCHEMA


def silver_record(schema, event_id, location_id, scheduled_ts, **overrides):
    from pyspark.sql.types import (
        ArrayType,
        BooleanType,
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        TimestampType,
    )

    record = {}
    for field in schema:
        kind = field.dataType
        if field.nullable:
            value = None
        elif isinstance(kind, StringType):
            value = "value"
        elif isinstance(kind, TimestampType):
            value = scheduled_ts
        elif isinstance(kind, (IntegerType, LongType)):
            value = 0
        elif isinstance(kind, DoubleType):
            value = 0.0
        elif isinstance(kind, BooleanType):
            value = False
        elif isinstance(kind, ArrayType):
            value = []
        else:
            raise AssertionError(f"Uncovered Silver test type {kind}")
        record[field.name] = value
    record.update(
        event_id=event_id,
        dataset_id="dataset-1",
        location_id=location_id,
        mapping_version="1",
        data_mode="sample",
        scheduled_ts=scheduled_ts,
        fetched_ts=scheduled_ts,
        processed_at=scheduled_ts,
        processing_run_id="silver-run",
        schema_version="1.0",
        bronze_uri="r2://sample-raw/bronze/test",
    )
    if schema is CAMERA_SILVER_SCHEMA:
        record.update(
            observation_id=event_id,
            camera_id="cam-01",
            source="camera",
            image_uri="r2://sample-traffic/bronze/camera/image.jpg",
            stale_indicator="unknown",
            car_count=0,
            motorcycle_count=0,
            bus_count=0,
            truck_count=0,
            total_vehicles=0,
        )
    record.update(overrides)
    return record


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
        "schema_version": "1.0",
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
    import src.gold.traffic_base as gold
    from src.gold.schema import SCHEMA_VERSION, TRAFFIC_BASE_SCHEMA

    sink = Sink(root=str(tmp_path))
    day = date(2026, 12, 20)
    output = f"{gold.DEFAULT_GOLD_OUTPUT_PREFIX}/date=2026-12-20"
    folder = tmp_path / output
    folder.mkdir(parents=True)
    (folder / "part-000.snappy.parquet").write_bytes(b"test")
    inventory = sink.inventory(output)
    marker = {
        "date": str(day),
        "output_prefix": gold.DEFAULT_GOLD_OUTPUT_PREFIX,
        "schema_version": SCHEMA_VERSION,
        "processing_run_id": "r1",
        "records": 1,
        "source": "traffic_base",
        "publishedAt": "2026-12-20T17:00:00Z",
        "bytes": 4,
        "input_fingerprint": "fp1",
    }
    sink.write_json(f"{output}/_SUCCESS.json", marker)
    assert gold.inspect_gold(sink, day, "fp1")["state"] == "inconsistent"
    sink.write_json(
        "gold/_metadata/schema/traffic_base_schema.json", TRAFFIC_BASE_SCHEMA.jsonValue()
    )
    sink.write_json(
        f"{gold.metadata_prefix()}/date={day}/quality_report.json",
        {"output_records": 1},
    )
    sink.write_json(
        f"{gold.metadata_prefix()}/date={day}/run_r1.json",
        {
            "input_fingerprint": "fp1",
            "output_prefix": gold.DEFAULT_GOLD_OUTPUT_PREFIX,
            "output_inventory": inventory,
            "output_bytes": 4,
        },
    )
    assert gold.inspect_gold(sink, day, "fp1")["state"] == "complete"
    assert gold.inspect_gold(sink, day, "fp2")["state"] == "changed_input"
    (folder / "part-000.snappy.parquet").write_bytes(b"changed")
    assert gold.inspect_gold(sink, day, "fp1")["state"] == "inconsistent"


def test_publish_marker_last_and_idempotent_with_mocked_spark(tmp_path, monkeypatch):
    import src.gold.traffic_base as gold

    sink = Sink(root=str(tmp_path))
    day = date(2026, 12, 20)
    inventories = [{"files": [{"key": "silver/tomtom/file.parquet"}]}]
    monkeypatch.setattr(gold, "input_fingerprint", lambda *args, **kwargs: "stable")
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
    meta = gold.metadata_prefix()

    def verify_marker_is_last(key, obj, **kwargs):
        if key.endswith("_SUCCESS.json"):
            assert sink.head("gold/_metadata/schema/traffic_base_schema.json")
            assert sink.head(f"{meta}/date={day}/quality_report.json")
            assert sink.head(f"{meta}/date={day}/run_r1.json")
        return original_write(key, obj, **kwargs)

    monkeypatch.setattr(sink, "write_json", verify_marker_is_last)
    report = {"output_records": 1}
    result = gold.publish(FakeSpark(), sink, day, inventories, FakeFrame(), report, "r1")
    assert result["state"] == "complete"
    assert (tmp_path / "gold/traffic_base/date=2026-12-20").exists() is False
    assert (tmp_path / "gold/traffic_base_v2/date=2026-12-20/_SUCCESS.json").exists()
    assert (
        gold.publish(FakeSpark(), sink, day, inventories, FakeFrame(), report, "r2")["state"]
        == "complete"
    )
    monkeypatch.setattr(gold, "input_fingerprint", lambda *args, **kwargs: "changed")
    with pytest.raises(RuntimeError, match="changed_input"):
        gold.publish(FakeSpark(), sink, day, inventories, FakeFrame(), report, "r3")


class _PublishFrame:
    def __init__(self, value="gold-row"):
        self.value = value

    def exceptAll(self, other):
        return _CountFrame(0 if self.value == other.value else 1)


class _CountFrame:
    def __init__(self, count):
        self.value = count

    def limit(self, _number):
        return self

    def count(self):
        return self.value


class _PublishReader:
    def parquet(self, *_paths):
        return _PublishFrame()


class _PublishSpark:
    read = _PublishReader()


def _publication_fixture(tmp_path, monkeypatch, *, fingerprint="stable"):
    import src.gold.traffic_base as gold

    sink = Sink(root=str(tmp_path))
    day = date(2026, 12, 20)
    inventories = [{"source": "camera", "date": str(day), "fingerprint": "input", "files": []}]
    monkeypatch.setattr(gold, "input_fingerprint", lambda *args, **kwargs: fingerprint)
    monkeypatch.setattr(gold, "discover_day", lambda *_args, **_kwargs: inventories)
    monkeypatch.setattr(gold, "validate_gold", lambda *_args: 1)

    def write_stage(_frame, prefix):
        folder = tmp_path / prefix
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "part-00000.snappy.parquet").write_bytes(b"gold-row")

    monkeypatch.setattr(sink, "parquet", write_stage)
    return gold, sink, day, inventories


def test_staging_publication_reuses_checkpoint_and_recovers_before_marker(tmp_path, monkeypatch):
    gold, sink, day, inventories = _publication_fixture(tmp_path, monkeypatch)
    original_same_or_create = sink.same_or_create
    failed = False

    def interrupt_marker(key, value):
        nonlocal failed
        if key.endswith("_SUCCESS.json") and not failed:
            failed = True
            raise RuntimeError("interrupted before completion marker")
        return original_same_or_create(key, value)

    monkeypatch.setattr(sink, "same_or_create", interrupt_marker)
    with pytest.raises(RuntimeError, match="interrupted"):
        gold.publish(
            _PublishSpark(), sink, day, inventories, _PublishFrame(), {"output_records": 1}, "run-a"
        )
    assert sink.head(f"{gold.DEFAULT_GOLD_OUTPUT_PREFIX}/date={day}/_SUCCESS.json") is None
    staged = gold.inspect_staging(sink, day, "stable")
    assert staged["state"] == "complete"
    assert sink.inventory(f"{gold.DEFAULT_GOLD_OUTPUT_PREFIX}/date={day}")

    def must_not_rewrite(_frame, _prefix):
        raise AssertionError("verified staging was rewritten during recovery")

    monkeypatch.setattr(sink, "parquet", must_not_rewrite)
    result = gold.publish(
        _PublishSpark(), sink, day, inventories, _PublishFrame(), {"output_records": 1}, "run-b"
    )
    assert result["state"] == "complete"
    assert result["marker"]["processing_run_id"] == "run-a"


def test_partial_staging_is_removed_only_within_its_fingerprint_prefix(tmp_path, monkeypatch):
    gold, sink, day, inventories = _publication_fixture(tmp_path, monkeypatch)
    stage = gold.staging_prefix(day, "stable")
    partial = tmp_path / stage / "part-00000.snappy.parquet"
    other = tmp_path / gold.staging_prefix(day, "other") / "part-00000.snappy.parquet"
    other.parent.mkdir(parents=True)
    other.write_bytes(b"another-job")

    attempts = 0

    def interrupted_write(_frame, prefix):
        nonlocal attempts
        attempts += 1
        folder = tmp_path / prefix
        folder.mkdir(parents=True, exist_ok=True)
        if attempts == 1:
            (folder / "part-00000.snappy.parquet").write_bytes(b"truncated")
            raise RuntimeError("interrupted staging write")
        (folder / "part-00000.snappy.parquet").write_bytes(b"gold-row")

    monkeypatch.setattr(sink, "parquet", interrupted_write)
    with pytest.raises(RuntimeError, match="interrupted staging write"):
        gold.publish(
            _PublishSpark(),
            sink,
            day,
            inventories,
            _PublishFrame(),
            {"output_records": 1},
            "run-old",
        )
    assert partial.read_bytes() == b"truncated"
    result = gold.publish(
        _PublishSpark(), sink, day, inventories, _PublishFrame(), {"output_records": 1}, "run-new"
    )
    assert result["state"] == "complete"
    assert partial.read_bytes() == b"gold-row"
    assert other.read_bytes() == b"another-job"


def test_incomplete_final_without_matching_checkpoint_fails_closed(tmp_path, monkeypatch):
    gold, sink, day, inventories = _publication_fixture(tmp_path, monkeypatch)
    final = tmp_path / gold.DEFAULT_GOLD_OUTPUT_PREFIX / f"date={day}"
    final.mkdir(parents=True)
    (final / "part-foreign.parquet").write_bytes(b"unknown")
    with pytest.raises(RuntimeError, match="no verified staging checkpoint"):
        gold.publish(
            _PublishSpark(),
            sink,
            day,
            inventories,
            _PublishFrame(),
            {"output_records": 1},
            "run-new",
        )
    assert (final / "part-foreign.parquet").read_bytes() == b"unknown"


def test_completed_legacy_gold_is_never_overwritten_by_versioned_publication(tmp_path, monkeypatch):
    gold, sink, day, inventories = _publication_fixture(tmp_path, monkeypatch)
    legacy = tmp_path / gold.LEGACY_GOLD_PREFIX / f"date={day}"
    legacy.mkdir(parents=True)
    original = legacy / "part-legacy.parquet"
    original.write_bytes(b"published legacy Gold")
    result = gold.publish(
        _PublishSpark(), sink, day, inventories, _PublishFrame(), {"output_records": 1}, "run-new"
    )
    assert result["state"] == "complete"
    assert original.read_bytes() == b"published legacy Gold"


def test_gold_fingerprint_covers_schema_mapping_collection_and_output_prefix(monkeypatch):
    import src.gold.traffic_base as gold

    inventory = [{"source": "camera", "date": "2026-12-20", "fingerprint": "input"}]
    base = gold.input_fingerprint(
        inventory, date(2026, 12, 20), output_prefix="gold/traffic_base_v2"
    )
    changed_prefix = gold.input_fingerprint(
        inventory, date(2026, 12, 20), output_prefix="gold/traffic_base_v3"
    )
    from src.common import location_mapping

    original_resolver = location_mapping.resolve_mapping_for_mode

    def changed_mapping_resolver(mode, config_dir=None):
        resolved = original_resolver(mode, config_dir)
        return {**resolved, "camera_mapping": {"loc": "cam-new"}}

    monkeypatch.setattr(location_mapping, "resolve_mapping_for_mode", changed_mapping_resolver)
    changed_mapping = gold.input_fingerprint(
        inventory, date(2026, 12, 20), output_prefix="gold/traffic_base_v2"
    )
    assert base != changed_prefix != changed_mapping
    for invalid in (
        "gold/traffic_base",
        "gold/_staging/x",
        "gold/../outside",
        "/gold/traffic_base_v2",
    ):
        with pytest.raises(ValueError, match="GOLD_OUTPUT_PREFIX"):
            gold.resolve_output_prefix(invalid)


def test_transient_r2_errors_retry_with_bound_and_auth_errors_do_not_retry(monkeypatch):
    from botocore.exceptions import ClientError

    import src.streaming.common.sink as sink_module

    delays = []
    monkeypatch.setattr(sink_module.time, "sleep", delays.append)
    monkeypatch.setattr(sink_module.random, "uniform", lambda _low, _high: 0.2)

    class FlakyClient:
        calls = 0

        def head_object(self, **_kwargs):
            self.calls += 1
            if self.calls < 3:
                raise ClientError({"Error": {"Code": "SlowDown"}}, "HeadObject")
            return {"ETag": "stable", "ContentLength": 1}

    client = FlakyClient()
    assert Sink(client=client, bucket="unit", retry_attempts=2).head("key")["ETag"] == "stable"
    assert client.calls == 3
    assert delays == pytest.approx([0.7, 1.2])

    class DeniedClient:
        calls = 0

        def head_object(self, **_kwargs):
            self.calls += 1
            raise ClientError({"Error": {"Code": "AccessDenied"}}, "HeadObject")

    denied = DeniedClient()
    with pytest.raises(ClientError):
        Sink(client=denied, bucket="unit", retry_attempts=5).head("key")
    assert denied.calls == 1


def test_gold_partition_lock_contention_fails_without_removing_owner(tmp_path, monkeypatch):
    import src.gold.traffic_base as gold

    sink = Sink(root=str(tmp_path))
    key = gold.partition_lock_key(date(2026, 12, 20))
    sink.write_json(key, {"owner": "active-writer"})
    with pytest.raises(RuntimeError, match="Day lock held"):
        with sink.lock(key, "second-writer"):
            raise AssertionError("contending writer acquired Gold lock")
    assert sink.read_json(key)["owner"] == "active-writer"


def test_multi_date_resume_skips_completed_and_recovers_staged_date(tmp_path, monkeypatch):
    import src.gold.traffic_base as gold

    sink = Sink(root=str(tmp_path))
    day1, day2, day3 = (date(2026, 12, number) for number in (20, 21, 22))
    inventories_by_day = {
        day: [{"source": "camera", "date": str(day), "fingerprint": f"input-{day}", "files": []}]
        for day in (day1, day2, day3)
    }
    monkeypatch.setattr(
        gold, "discover_day", lambda _sink, day, _collection=None: inventories_by_day[day]
    )
    monkeypatch.setattr(gold, "input_fingerprint", lambda inventory, day, *_a, **_k: f"fp-{day}")
    monkeypatch.setattr(gold, "validate_gold", lambda *_args: 1)
    built = []

    def builder(_spark, _sink, day, _inventory, _mode, _collection, _run_id):
        built.append(day)
        return _PublishFrame(), {"output_records": 1}

    monkeypatch.setattr(gold, "build_gold_day", builder)

    def stage(_frame, prefix):
        folder = tmp_path / prefix
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "part-00000.snappy.parquet").write_bytes(b"row")

    monkeypatch.setattr(sink, "parquet", stage)
    monkeypatch.setattr(_PublishReader, "parquet", lambda _self, *_paths: _PublishFrame())
    original = sink.same_or_create
    interrupt_once = True

    def interrupt_day2_marker(key, value):
        nonlocal interrupt_once
        if key == f"{gold.DEFAULT_GOLD_OUTPUT_PREFIX}/date={day2}/_SUCCESS.json" and interrupt_once:
            interrupt_once = False
            raise RuntimeError("interrupted day two")
        return original(key, value)

    monkeypatch.setattr(sink, "same_or_create", interrupt_day2_marker)
    gold.process_partition(_PublishSpark(), sink, day1, "sample", None)
    with pytest.raises(RuntimeError, match="interrupted day two"):
        gold.process_partition(_PublishSpark(), sink, day2, "sample", None)
    assert built == [day1, day2]

    monkeypatch.setattr(sink, "same_or_create", original)
    assert (
        gold.process_partition(_PublishSpark(), sink, day1, "sample", None)["state"] == "complete"
    )
    assert (
        gold.process_partition(_PublishSpark(), sink, day2, "sample", None)["state"] == "complete"
    )
    assert (
        gold.process_partition(_PublishSpark(), sink, day3, "sample", None)["state"] == "complete"
    )
    assert built == [day1, day2, day3]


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
            "schema_version": "1.0",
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
        "  - location_id: a\n    camera_id: ca\n"
        "  - location_id: b\n    camera_id: cb\n"
        "  - location_id: c\n    camera_id: cc\n"
        "  - location_id: d\n    camera_id: cd\n"
    )
    (tmp_path / "location_mappings.yaml").write_text(
        "mappings:\n  - data_mode: sample\n    dataset_id: test-dataset\n"
        "    mapping_version: test\n    config: locations.yaml\n"
    )
    monkeypatch.setenv("CONFIG_DIR", str(tmp_path))
    assert configured_locations("sample", "test-dataset", "test") == ("test", ["a", "b", "c", "d"])



def test_mapping_versions_resolve_by_full_identity_with_shared_dataset_id():
    from src.common.location_mapping import resolve_mapping

    sample = resolve_mapping("sample", "hcmc-traffic-v2", "1")
    real = resolve_mapping("real", "hcmc-traffic-v2", "2")
    assert sample["dataset_id"] == real["dataset_id"]
    assert sample["mapping_version"] == "1"
    assert real["mapping_version"] == "2"
    assert sample["location_ids"] == real["location_ids"]
    assert sample["camera_mapping"]["loc-01"] != real["camera_mapping"]["loc-01"]
    with pytest.raises(ValueError, match="Unsupported or ambiguous"):
        resolve_mapping("sample", "hcmc-traffic-v2", "2")
    with pytest.raises(ValueError, match="Unsupported or ambiguous"):
        resolve_mapping("real", "unknown-dataset", "2")



def test_silver_mapping_identity_and_camera_pair_are_fail_closed(spark):
    from src.common.location_mapping import resolve_mapping, validate_mapping_frame

    sample_mapping = resolve_mapping("sample", "hcmc-traffic-v2", "1")
    real_mapping = resolve_mapping("real", "hcmc-traffic-v2", "2")
    row = silver_record(
        CAMERA_SILVER_SCHEMA,
        "camera-event",
        "loc-01",
        datetime(2026, 12, 20, 10, 0),
        data_mode="sample",
        dataset_id="hcmc-traffic-v2",
        mapping_version="1",
        camera_id=sample_mapping["camera_mapping"]["loc-01"],
    )
    camera = spark.createDataFrame([row], CAMERA_SILVER_SCHEMA)
    validate_mapping_frame(camera, "camera", sample_mapping)
    with pytest.raises(ValueError, match="outside its resolved location mapping"):
        validate_mapping_frame(camera, "camera", real_mapping)


def test_sample_fingerprint_keeps_pre_merge_full_day_contract():
    import hashlib
    import json

    import src.gold.traffic_base as gold
    from src.common.location_mapping import resolve_mapping
    from src.gold.schema import SCHEMA_VERSION, TRAFFIC_BASE_SCHEMA

    inventory = [
        {"source": source, "date": "2026-12-14", "fingerprint": f"{source}-etag"}
        for source in ("tomtom", "weather", "camera")
    ]
    mapping = resolve_mapping("sample", "hcmc-traffic-v2", "1")
    previous_identity = {
        "data_mode": "sample",
        "inputs": sorted((item["source"], item["date"], item["fingerprint"]) for item in inventory),
        "output_prefix": gold.DEFAULT_GOLD_OUTPUT_PREFIX,
        "gold_schema_version": SCHEMA_VERSION,
        "gold_schema": TRAFFIC_BASE_SCHEMA.jsonValue(),
        "gold_transform_version": gold.GOLD_TRANSFORM_VERSION,
        "silver_schema_version": gold.SILVER_SCHEMA_VERSION,
        "silver_schemas": {name: schema.jsonValue() for name, schema in gold.SCHEMAS.items()},
        "source_paths": gold.SOURCE_PATHS,
        "join_keys": gold.JOIN_KEYS,
        "slot_minutes": gold.SLOT_MINUTES,
        "timezone": gold.GOLD_TIMEZONE,
        "locations": ("1", ["loc-01", "loc-02", "loc-03", "loc-04"]),
        "camera_mapping": mapping["camera_mapping"],
        "collection_window": None,
    }
    expected = hashlib.sha256(
        json.dumps(previous_identity, sort_keys=True, separators=(",", ":"), default=str).encode()
    ).hexdigest()
    assert gold.input_fingerprint(
        inventory,
        date(2026, 12, 14),
        gold.collection_window(
            "sample", "2026-12-13T00:00:00Z", "2026-12-23T00:00:00Z"
        ),
        output_prefix=gold.DEFAULT_GOLD_OUTPUT_PREFIX,
        mode="sample",
    ) == expected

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
    assert seen == [(s, date(2026, 12, 13)) for s in ("tomtom", "weather", "camera")]
    seen.clear()
    gold.discover_day(None, date(2026, 12, 14), collection)
    assert seen == [
        (source, utc_day)
        for source in ("tomtom", "weather", "camera")
        for utc_day in (date(2026, 12, 13), date(2026, 12, 14))
    ]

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


def test_camera_discovery_metadata_path_and_images_contract(tmp_path):
    day = date(2026, 12, 20)
    prefix = f"silver/camera/metadata/date={day}"
    folder = tmp_path / prefix
    folder.mkdir(parents=True)
    (folder / "part-000.snappy.parquet").write_bytes(b"camera")
    sink = Sink(root=str(tmp_path))
    marker = {
        "source": "camera",
        "date": str(day),
        "records": 1,
        "batches": 1,
        "images": 1,
        "publishedAt": "2026-12-20T17:00:00Z",
        "bytes": 6,
        "schema_version": "1.0",
        "processing_run_id": "camera-run",
    }
    sink.write_json(f"{prefix}/_SUCCESS.json", marker)
    assert discover_partition(sink, "camera", day)["source"] == "camera"
    marker["images"] = 0
    sink.write_json(f"{prefix}/_SUCCESS.json", marker, replace=True)
    with pytest.raises(ValueError, match="marker lineage or counts"):
        discover_partition(sink, "camera", day)


def test_camera_partition_schema_and_logical_quality_validation(spark, tmp_path):
    from src.gold.traffic_base import read_partition, validate_silver

    day = date(2026, 12, 20)
    timestamp = datetime(2026, 12, 20, 1, 0, 18)
    frame = spark.createDataFrame(
        [silver_record(CAMERA_SILVER_SCHEMA, "cam-event", "loc-01", timestamp)],
        CAMERA_SILVER_SCHEMA,
    )
    validate_silver(frame, "camera")
    sink = Sink(spark=spark, root=str(tmp_path))
    prefix = f"silver/camera/metadata/date={day}"
    sink.parquet(frame, prefix)
    inventory = sink.inventory(prefix)
    marker = {
        "source": "camera",
        "date": str(day),
        "records": 1,
        "batches": 1,
        "images": 1,
        "publishedAt": "2026-12-20T17:00:00Z",
        "bytes": sum(item["bytes"] for item in inventory),
        "schema_version": "1.0",
        "processing_run_id": "silver-run",
    }
    sink.write_json(f"{prefix}/_SUCCESS.json", marker)
    discovered = discover_partition(sink, "camera", day)
    readback = read_partition(spark, sink, discovered)
    assert readback.count() == 1
    invalid = frame.withColumn("car_count", F.lit(-1))
    with pytest.raises(ValueError, match="vehicle count"):
        validate_silver(invalid, "camera")


def test_three_source_full_outer_join_preserves_camera_only_zero_and_missing(spark):
    from src.gold.traffic_base import quality_report, transform

    day = date(2026, 12, 20)
    base = datetime(2026, 12, 19, 17, 0, 18)
    mapping = {
        "loc-01": "cam-01",
        "loc-02": "cam-02",
        "loc-03": "cam-03",
        "loc-04": "cam-04",
    }
    tomtom_rows = [silver_record(TOMTOM_SILVER_SCHEMA, "t1", "loc-01", base)]
    weather_rows = [silver_record(WEATHER_SILVER_SCHEMA, "w1", "loc-01", base)]
    camera_rows = [
        silver_record(CAMERA_SILVER_SCHEMA, "c-zero", "loc-01", base, camera_id="cam-01"),
        silver_record(
            CAMERA_SILVER_SCHEMA,
            "c-only",
            "loc-01",
            base + timedelta(minutes=10),
            camera_id="cam-01",
            car_count=1,
            total_vehicles=1,
            avg_confidence=0.8,
        ),
    ]
    tomtom = spark.createDataFrame(tomtom_rows, TOMTOM_SILVER_SCHEMA)
    weather = spark.createDataFrame(weather_rows, WEATHER_SILVER_SCHEMA)
    camera = spark.createDataFrame(camera_rows, CAMERA_SILVER_SCHEMA)
    joined = join_sources(tomtom, weather, camera, camera_mapping=mapping)
    grid = build_grid(joined, day, mapping=("1", list(mapping)))
    gold = transform(grid, "gold-run", datetime(2026, 12, 20, tzinfo=UTC))
    rows = {
        row.scheduled_ts: row
        for row in gold.filter(F.col("location_id") == "loc-01").collect()
        if row.scheduled_ts is not None
    }
    zero = rows[base]
    camera_only = rows[base + timedelta(minutes=10)]
    assert gold.count() == 576
    assert zero.camera_event_id == "c-zero" and not zero.camera_missing
    assert zero.total_vehicles == 0 and zero.avg_confidence is None
    assert camera_only.camera_event_id == "c-only" and not camera_only.camera_missing
    assert camera_only.tomtom_missing and camera_only.weather_missing
    assert camera_only.car_count == camera_only.total_vehicles == 1
    report = quality_report(
        gold,
        day,
        {"tomtom": 1, "weather": 1, "camera": 2},
        {"tomtom": 1, "weather": 1, "camera": 2},
        joined_count=joined.count(),
    )
    assert report["output_records"] == report["distinct_gold_primary_keys"] == 576
    assert report["duplicate_gold_primary_keys"] == 0
    assert report["tomtom_records"] == report["weather_records"] == 1
    assert report["camera_records"] == 2 and report["matched_all_three"] == 1
    assert report["camera_quality"]["zero_vehicle_images"] == 1
    assert report["camera_quality"]["camera_null_avg_confidence"] == 1


def test_camera_mapping_and_composite_conflicts_are_rejected(spark):
    timestamp = datetime(2026, 12, 19, 17, 0, 18)
    mapping = {"loc-01": "cam-01"}
    camera = spark.createDataFrame(
        [silver_record(CAMERA_SILVER_SCHEMA, "c1", "loc-01", timestamp, camera_id="other")],
        CAMERA_SILVER_SCHEMA,
    )
    with pytest.raises(ValueError, match="configured camera mapping"):
        from src.gold.traffic_base import validate_camera_mapping

        validate_camera_mapping(camera, mapping)

    conflict = spark.createDataFrame(
        [
            silver_record(CAMERA_SILVER_SCHEMA, "c1", "loc-01", timestamp, camera_id="cam-01"),
            silver_record(CAMERA_SILVER_SCHEMA, "c2", "loc-01", timestamp, camera_id="cam-01"),
        ],
        CAMERA_SILVER_SCHEMA,
    )
    with pytest.raises(ValueError, match="duplicate or conflicting composite"):
        validate_keys(conflict, "camera")


def test_camera_observations_in_one_gold_slot_are_rejected(spark):
    timestamp = datetime(2026, 12, 19, 17, 0, 18)
    mapping = {f"loc-0{i}": f"cam-0{i}" for i in range(1, 5)}
    empty_tomtom = spark.createDataFrame([], TOMTOM_SILVER_SCHEMA)
    empty_weather = spark.createDataFrame([], WEATHER_SILVER_SCHEMA)
    camera = spark.createDataFrame(
        [
            silver_record(CAMERA_SILVER_SCHEMA, "c1", "loc-01", timestamp, camera_id="cam-01"),
            silver_record(
                CAMERA_SILVER_SCHEMA,
                "c2",
                "loc-01",
                timestamp + timedelta(seconds=4),
                camera_id="cam-01",
            ),
        ],
        CAMERA_SILVER_SCHEMA,
    )
    joined = join_sources(empty_tomtom, empty_weather, camera, camera_mapping=mapping)
    with pytest.raises(ValueError, match="same Gold time slot"):
        build_grid(joined, date(2026, 12, 20), mapping=("1", list(mapping)))


def test_input_fingerprint_includes_camera_inventory():
    from src.gold.traffic_base import input_fingerprint

    tomtom = {"source": "tomtom", "date": "2026-12-13", "fingerprint": "t"}
    weather = {"source": "weather", "date": "2026-12-13", "fingerprint": "w"}
    camera = {"source": "camera", "date": "2026-12-13", "fingerprint": "c1"}
    first = input_fingerprint([tomtom, weather, camera])
    camera["fingerprint"] = "c2"
    assert input_fingerprint([tomtom, weather, camera]) != first
