import math

from conftest import DAY, weather, write_bronze
from src.streaming.silver import run_silver


def run(spark, env, lines):
    write_bronze(env, "weather", lines)
    log = run_silver(spark, "weather", DAY)
    rows = {r.event_id: r for r in spark.read.parquet(
        str(env / "out" / "silver" / "weather" / f"date={DAY}")).collect()}
    q = spark.read.parquet(str(env / "out" / "silver" / "_quarantine" / "weather" / f"date={DAY}"))
    return log, rows, {r.event_id: set(r.quarantine_reason) for r in q.collect()}


def test_timezone_and_features(spark, env):
    log, rows, _ = run(spark, env, [
        weather("utc", f"{DAY}T10:00", 0),
        weather("vn", f"{DAY}T17:00", 25200),                 # local time, +07:00 -> 10:00 UTC
        weather("z", f"{DAY}T10:00:00Z", 25200),              # explicit zone wins
        weather("rain", rain=2.0, precipitation=1.0, wind_speed_10m=10, weather_code=61),
    ])
    assert {rows[k].hour_of_day for k in ("utc", "vn", "z", "rain")} == {10}
    r = rows["rain"]
    assert r.is_raining and r.has_precipitation and r.weather_condition == "drizzle_or_rain"
    assert r.rain_wind_interaction == 20.0 and r.precipitation_wind_interaction == 10.0
    assert math.isclose(rows["utc"].hour_sin, math.sin(2 * math.pi * 10 / 24))
    assert rows["utc"].day_of_week == 6 and rows["utc"].is_weekend     # 2026-12-20 is a Sunday
    assert rows["utc"].weather_observation_age_seconds == 5.0
    assert rows["utc"].temperature_humidity_interaction == 21.0


def test_invalid_records_are_quarantined_not_imputed(spark, env):
    log, rows, q = run(spark, env, [
        weather("ok"),
        weather("nulltemp", temperature_2m="DROP"),
        weather("nullrain", rain="DROP"),
        weather("wmo", weather_code=42),
        weather("negprec", precipitation=-1),
        weather("badtime", when="not-a-time"),
        weather("future", when=f"{DAY}T11:00"),               # after fetched_ts (10:00:05)
        weather("hum", relative_humidity_2m=120),
    ])
    assert set(rows) == {"ok"}
    assert q["nulltemp"] == {"MISSING_TEMPERATURE_2M"}
    assert q["nullrain"] == {"MISSING_RAIN"}
    assert "INVALID_WMO_CODE" in q["wmo"]
    assert "NEGATIVE_PRECIPITATION" in q["negprec"]
    assert "MISSING_CURRENT_TIME" in q["badtime"]
    assert "OBSERVATION_AFTER_FETCH" in q["future"]
    assert "HUMIDITY_OUT_OF_RANGE" in q["hum"]
    assert log["input_records"] == log["silver_records"] + log["quarantined_records"]


def test_rain_greater_than_precipitation_is_only_a_warning(spark, env):
    import json
    log, rows, _ = run(spark, env, [weather("a", rain=3.0, precipitation=1.0)])
    assert "a" in rows
    rep = json.loads((env / "out" / "silver" / "_metadata" / "quality_reports" / "weather"
                      / f"date={DAY}" / "quality_report.json").read_text())
    assert rep["warnings"]["rain_greater_than_precipitation"] == 1


def test_time_zone_variants_normalise_to_utc(spark, env):
    cases = {"a": (f"{DAY}T10:00:00Z", 0), "b": (f"{DAY}T10:00:00+07:00", 0),
             "c": (f"{DAY}T05:00:00-0500", 0), "d": (f"{DAY}T10:00Z", 0),
             "e": (f"{DAY}T17:00", 25200), "f": (f"{DAY}T05:00", -18000)}
    write_bronze(env, "weather", [weather(k, when=w, offset=o) for k, (w, o) in cases.items()])
    run_silver(spark, "weather", DAY)
    rows = {r.event_id: r.current_time.strftime("%H:%M")
            for r in spark.read.parquet(str(env / "out" / "silver" / "weather" / f"date={DAY}")).collect()}
    assert rows == {"a": "10:00", "b": "03:00", "c": "10:00", "d": "10:00",
                    "e": "10:00", "f": "10:00"}
