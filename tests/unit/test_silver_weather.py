import json
import math

from conftest import DAY, weather, write_bronze
from src.streaming.silver import run_silver


def run(spark, env, lines):
    write_bronze(env, "weather", lines)
    log = run_silver(spark, "weather", DAY, write=True)
    rows = {
        r.event_id: r
        for r in spark.read.parquet(
            str(env / "out" / "silver" / "weather" / f"date={DAY}")
        ).collect()
    }
    files = [str(p) for p in (env / "out").rglob("part-*.parquet") if "/quarantine/" in str(p)]
    errors = {}
    if files:
        for row in spark.read.parquet(*files).collect():
            errors[row.event_id] = set(row.quarantine_reason)
    return log, rows, errors


def test_timezone_and_features(spark, env):
    log, rows, _ = run(
        spark,
        env,
        [
            weather("utc", f"{DAY}T10:00", 0, location_id="loc-01"),
            weather(
                "vn", f"{DAY}T17:00", 25200, location_id="loc-02"
            ),  # local time, +07:00 -> 10:00 UTC
            weather(
                "z", f"{DAY}T10:00:00Z", 25200, location_id="loc-03"
            ),  # explicit zone wins
            weather(
                "rain",
                rain=2.0,
                precipitation=1.0,
                wind_speed_10m=10,
                weather_code=61,
                location_id="loc-04",
            ),
        ],
    )
    assert {rows[k].hour_of_day for k in ("utc", "vn", "z", "rain")} == {10}
    r = rows["rain"]
    assert r.is_raining and r.has_precipitation and r.weather_condition == "drizzle_or_rain"
    assert r.rain_wind_interaction == 20.0 and r.precipitation_wind_interaction == 10.0
    assert math.isclose(rows["utc"].hour_sin, math.sin(2 * math.pi * 10 / 24))
    assert rows["utc"].day_of_week == 6 and rows["utc"].is_weekend  # 2026-12-20 is a Sunday
    assert rows["utc"].weather_observation_age_seconds == 5.0
    assert rows["utc"].temperature_humidity_interaction == 21.0


def test_invalid_records_are_quarantined_not_imputed(spark, env):
    log, rows, q = run(
        spark,
        env,
        [
            weather("ok"),
            weather("nulltemp", temperature_2m="DROP"),
            weather("nullrain", rain="DROP"),
            weather("wmo", weather_code=42),
            weather("negprec", precipitation=-1),
            weather("badtime", when="not-a-time"),
            weather("future", when=f"{DAY}T11:00"),  # after fetched_ts (10:00:05)
            weather("hum", relative_humidity_2m=120),
        ],
    )
    assert set(rows) == {"ok"}
    assert q["nulltemp"] == {"MISSING_TEMPERATURE_2M"}
    assert q["nullrain"] == {"MISSING_RAIN"}
    assert "INVALID_WMO_CODE" in q["wmo"]
    assert "NEGATIVE_PRECIPITATION" in q["negprec"]
    assert "MISSING_CURRENT_TIME" in q["badtime"]
    assert "OBSERVATION_AFTER_FETCH" in q["future"]
    assert "HUMIDITY_OUT_OF_RANGE" in q["hum"]
    assert log["metrics"]["bronze_records"] == len(rows) + len(q)


def test_rain_greater_than_precipitation_is_only_a_warning(spark, env):
    import json

    log, rows, _ = run(spark, env, [weather("a", rain=3.0, precipitation=1.0)])
    assert "a" in rows
    rep = json.loads(
        (
            env
            / "out"
            / "silver"
            / "_metadata"
            / "quality_reports"
            / "weather"
            / f"date={DAY}"
            / "quality_report.json"
        ).read_text()
    )
    assert rep["warnings"]["rain_greater_than_precipitation"] == 1


def test_time_zone_variants_normalise_to_utc(spark, env):
    cases = {
        "a": (f"{DAY}T10:00:00Z", 0, "loc-01", f"{DAY}T10:00:00Z"),
        "b": (f"{DAY}T10:00:00+07:00", 0, "loc-02", f"{DAY}T10:00:00Z"),
        "c": (f"{DAY}T05:00:00-0500", 0, "loc-03", f"{DAY}T10:00:00Z"),
        "d": (f"{DAY}T10:00Z", 0, "loc-04", f"{DAY}T10:00:00Z"),
        "e": (f"{DAY}T17:00", 25200, "loc-01", f"{DAY}T09:50:00Z"),
        "f": (f"{DAY}T05:00", -18000, "loc-02", f"{DAY}T09:50:00Z"),
    }
    write_bronze(
        env,
        "weather",
        [
            weather(
                event_id,
                when=when,
                offset=offset,
                location_id=location_id,
                scheduled_ts=scheduled_ts,
            )
            for event_id, (when, offset, location_id, scheduled_ts) in cases.items()
        ],
    )
    run_silver(spark, "weather", DAY, write=True)
    rows = {
        r.event_id: r.current_time.strftime("%H:%M")
        for r in spark.read.parquet(
            str(env / "out" / "silver" / "weather" / f"date={DAY}")
        ).collect()
    }
    assert rows == {
        "a": "10:00",
        "b": "03:00",
        "c": "10:00",
        "d": "10:00",
        "e": "10:00",
        "f": "10:00",
    }


def test_units_types_and_equal_values_in_distinct_slots(spark):
    from src.streaming.silver import prepare_day

    lines = []
    for event_id, minute in (("first-slot", "00"), ("second-slot", "10")):
        item = json.loads(weather(event_id, precipitation=0.1, rain=0.05, wind_speed_10m=10))
        item["metadata"].update(
            location_id="loc-01",
            scheduled_ts=f"{DAY}T10:{minute}:18Z",
            fetched_ts=f"{DAY}T10:{minute}:20Z",
        )
        item["content"]["current_units"] = {
            "precipitation": "inch",
            "rain": "inch",
            "wind_speed_10m": "m/s",
        }
        lines.append(json.dumps(item))
    wrong_unit = json.loads(weather("wrong-unit"))
    wrong_unit["content"]["current_units"] = {"rain": "unknown"}
    bad_event_time = json.loads(weather("invalid-event-time"))
    bad_event_time["metadata"]["event_ts"] = "not-a-timestamp"
    lines += [
        json.dumps(wrong_unit),
        weather("not-finite", temperature_2m=float("nan")),
        weather("wrong-type", rain="not-a-number"),
        json.dumps(bad_event_time),
    ]
    raw = spark.createDataFrame([(line,) for line in lines], "raw_json string")
    try:
        valid, _, report = prepare_day(
            raw,
            "weather",
            DAY,
            "sample",
            "r2://test/bronze",
            "test-units",
            f"{DAY}T12:00:00Z",
            ["loc-01"],
        )
        rows = valid.collect()
        assert len(rows) == 2 and report["duplicate_records"] == 0
        assert report["invalid_records"] == 4
        for row in rows:
            assert math.isclose(row.rain, 1.27) and math.isclose(row.precipitation, 2.54)
            assert row.wind_speed_10m == 36.0 and row.is_raining
            assert row.rain_unit == row.precipitation_unit == "mm"
            assert row.wind_speed_10m_unit == "km/h"
            assert row.scheduled_ts.second == 18 and row.event_ts is None
        reasons = report["validity_errors_by_reason"]
        assert all(
            name in reasons
            for name in (
                "UNSUPPORTED_UNIT_RAIN",
                "NON_FINITE_TEMPERATURE_2M",
                "SCHEMA_TYPE_MISMATCH",
                "INVALID_EVENT_TS",
            )
        )
        assert report["coverage"][0]["observed_slots"] == 2
        assert report["coverage"][0]["missing_slots"] == 142
    finally:
        spark.catalog.clearCache()
