"""Contract and recovery tests; transport is replaced by local fixtures only here."""

import json

import pytest

from conftest import DAY, tomtom, write_bronze
from src.streaming.common.bronze_reader import BronzeNotReady
from src.streaming.silver import run_silver


def read(spark, env):
    return spark.read.parquet(str(env / "out" / "silver" / "tomtom" / f"date={DAY}"))


def test_tomtom_rules(spark, env):
    lines = [
        tomtom("ok", location_id="loc-01"),
        tomtom("dup", location_id="loc-02"),
        tomtom("dup", location_id="loc-02"),
        tomtom("conf", location_id="loc-03"),
        tomtom("conf", flow={"currentSpeed": 99}, location_id="loc-03"),
        tomtom("nospeed", flow={"freeFlowSpeed": 40}, location_id="loc-04"),
        tomtom(
            "noconf",
            flow={"currentSpeed": 20, "freeFlowSpeed": 40},
            location_id="loc-02",
            scheduled_ts=f"{DAY}T10:10:00Z",
            fetched_ts=f"{DAY}T10:10:05Z",
        ),
        tomtom(
            "ff0",
            flow={"currentSpeed": 20, "freeFlowSpeed": 0},
            location_id="loc-03",
            scheduled_ts=f"{DAY}T10:10:00Z",
            fetched_ts=f"{DAY}T10:10:05Z",
        ),
        tomtom(
            "badconf",
            flow={"currentSpeed": 20, "freeFlowSpeed": 40, "confidence": 1.5},
            location_id="loc-04",
            scheduled_ts=f"{DAY}T10:10:00Z",
            fetched_ts=f"{DAY}T10:10:05Z",
        ),
        tomtom(None),
        "{bad",
        "not json",
    ]
    write_bronze(env, "tomtom", lines)
    result = run_silver(spark, "tomtom", DAY, write=True)
    rows = {r.event_id: r for r in read(spark, env).collect()}
    assert set(rows) == {"ok", "dup", "noconf", "ff0"}
    assert rows["ff0"].speed_ratio is None and rows["ok"].speed_ratio == 0.5
    assert result["records"] == 4
    reports = env / "out" / "silver" / "_metadata" / "quality_reports" / "tomtom" / f"date={DAY}"
    report = json.loads((reports / "quality_report.json").read_text())
    assert (
        report["input_records"]
        == report["valid_records"] + report["invalid_records"] + report["duplicate_records"]
    )
    assert report["validity_errors_by_reason"]["EVENT_ID_CONTENT_CONFLICT"] == 2


def test_skip_and_force(spark, env):
    """Old --force overwrite is intentionally replaced by create-only idempotency."""
    write_bronze(
        env, "tomtom", [tomtom("a", scheduled_ts=f"{DAY}T10:00:18Z", fetched_ts=f"{DAY}T10:00:20Z")]
    )
    first = run_silver(spark, "tomtom", DAY, write=True)
    before = list((env / "out").rglob("part-*.parquet"))
    assert run_silver(spark, "tomtom", DAY, write=True)["status"] == "skipped"
    assert list((env / "out").rglob("part-*.parquet")) == before
    assert first["records"] == 1
    assert read(spark, env).first().scheduled_ts.second == 18
    write_bronze(env, "tomtom", [tomtom("b")])
    with pytest.raises(RuntimeError, match="changed_input"):
        run_silver(spark, "tomtom", DAY, write=True)


@pytest.mark.parametrize("point", ["after_stage", "after_publish", "before_marker", "after_marker"])
def test_recover_without_replacement(spark, env, point):
    write_bronze(env, "tomtom", [tomtom("ok"), tomtom("ok")])
    with pytest.raises(RuntimeError, match="Injected failure"):
        run_silver(spark, "tomtom", DAY, write=True, test_id=point, failure_point=point)
    existing = {str(p): p.read_bytes() for p in (env / "out").rglob("*.parquet")}
    result = run_silver(spark, "tomtom", DAY, write=True, test_id=point)
    assert result["status"] in {"success", "skipped"}
    assert all(__import__("pathlib").Path(p).read_bytes() == data for p, data in existing.items())
    assert result["records"] == 1


def test_marker_without_parquet_and_no_marker(spark, env):
    write_bronze(env, "tomtom", [tomtom("a")])
    marker = env / "out" / "silver" / "tomtom" / f"date={DAY}" / "_SUCCESS.json"
    marker.parent.mkdir(parents=True)
    marker.write_text('{"processing_run_id":"unknown"}')
    with pytest.raises(RuntimeError, match="inconsistent"):
        run_silver(spark, "tomtom", DAY, write=True)
    marker.unlink()  # test-owned local fixture, never R2
    (env / "in" / "bronze" / "tomtom" / f"date={DAY}" / "_SUCCESS.json").unlink()
    with pytest.raises(BronzeNotReady):
        run_silver(spark, "tomtom", DAY, write=True)


def test_dry_run_does_not_create_outputs(spark, env):
    write_bronze(env, "tomtom", [tomtom("a")])
    assert run_silver(None, "tomtom", DAY)["status"] == "planned"
    assert not (env / "out").exists()


def test_global_dedup_and_composite_conflicts(spark):
    from src.streaming.silver import prepare_day

    lines = [
        tomtom("repeat", location_id="loc-01"),
        tomtom("repeat", location_id="loc-01"),
        tomtom("other-id", location_id="loc-01"),
        tomtom(
            "separate-slot",
            location_id="loc-01",
            scheduled_ts=f"{DAY}T10:10:18Z",
            fetched_ts=f"{DAY}T10:10:20Z",
        ),
    ]
    raw = spark.createDataFrame([(line,) for line in lines], "raw_json string")
    valid, invalid, report = prepare_day(
        raw, "tomtom", DAY, "sample", "r2://sample/bronze", "run", f"{DAY}T12:00:00Z", ["loc-01"]
    )
    assert [row.event_id for row in valid.select("event_id").collect()] == ["separate-slot"]
    assert report["duplicate_records"] == 1
    assert report["validity_errors_by_reason"]["COMPOSITE_KEY_CONFLICT"] == 2
    assert invalid.count() == 2
    spark.catalog.clearCache()
