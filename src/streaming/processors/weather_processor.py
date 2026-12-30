"""Bronze -> Weather Silver. All time features are UTC; local time is added in Gold."""

from pyspark.sql import functions as F

from src.streaming.common.quality import (
    common_rules,
    metadata_columns,
    parse_envelope,
    validate_and_dedup,
)
from src.streaming.schema.common_schema import WEATHER_CONTENT_SCHEMA

CURRENT = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "rain",
    "weather_code",
    "wind_speed_10m",
]
TOP = [
    "latitude",
    "longitude",
    "generationtime_ms",
    "utc_offset_seconds",
    "timezone",
    "timezone_abbreviation",
    "elevation",
]
# Warnings are counted in the quality report; they never quarantine a row.
# rain > precipitation is only a warning until the source's measurement periods are confirmed.
WARNINGS = {
    "rain_greater_than_precipitation": "rain > precipitation",
    "stale_observation_over_30min": "weather_observation_age_seconds > 1800",
    "unknown_weather_condition": "weather_condition = 'unknown'",
}

WMO = [
    0,
    1,
    2,
    3,
    45,
    48,
    51,
    53,
    55,
    56,
    57,
    61,
    63,
    65,
    66,
    67,
    71,
    73,
    75,
    77,
    80,
    81,
    82,
    85,
    86,
    95,
    96,
    99,
]


def transform_weather(raw, data_mode):
    c = F.col("_e.content")
    cur, units = c["current"], c["current_units"]
    time = cur["time"]
    # Spark returns NULL for "…T10:00Z" (zone but no seconds): add the seconds first.
    time = F.regexp_replace(time, r"T([0-9]{2}:[0-9]{2})(Z|[+-][0-9]{2}:?[0-9]{2})$", "T$1:00$2")
    parsed_time = F.to_timestamp(time)
    # A time without "Z"/offset is local to utc_offset_seconds: shift it back to UTC.
    has_zone = time.rlike("(Z|[+-][0-9]{2}:?[0-9]{2})$")
    utc_time = F.when(has_zone, parsed_time).otherwise(
        F.timestamp_seconds(parsed_time.cast("long") - c["utc_offset_seconds"])
    )

    df = parse_envelope(raw, WEATHER_CONTENT_SCHEMA).select(
        "raw_json",
        "_e",
        *metadata_columns(),
        F.col("_e.metadata.source").alias("_source"),
        F.col("_e.metadata.source").alias("source"),
        F.col("_e.metadata.content_type").alias("content_type"),
        F.col("_e.metadata.size_bytes").alias("size_bytes"),
        F.col("_e.metadata.schema_version").alias("bronze_schema_version"),
        *[c[n].alias(n) for n in TOP],
        units["time"].alias("time_unit"),
        units["interval"].alias("interval_unit"),
        *[units[n].alias(n + "_unit") for n in CURRENT],
        utc_time.alias("current_time"),
        cur["interval"].alias("current_interval"),
        *[cur[n].alias(n) for n in CURRENT],
    )
    # Open-Meteo normally uses the canonical units. Convert declared alternatives;
    # never guess units from numeric values. Missing unit labels stay nullable.
    for name in ("precipitation", "rain"):
        df = df.withColumn(
            name, F.when(F.col(name + "_unit") == "inch", F.col(name) * 25.4).otherwise(F.col(name))
        )
        df = df.withColumn(
            name + "_unit",
            F.when(F.col(name + "_unit") == "inch", "mm").otherwise(F.col(name + "_unit")),
        )
    df = df.withColumn(
        "wind_speed_10m",
        F.when(F.col("wind_speed_10m_unit") == "m/s", F.col("wind_speed_10m") * 3.6).otherwise(
            F.col("wind_speed_10m")
        ),
    )
    df = df.withColumn(
        "wind_speed_10m_unit",
        F.when(F.col("wind_speed_10m_unit") == "m/s", "km/h").otherwise(
            F.col("wind_speed_10m_unit")
        ),
    )
    hour = F.hour("current_time")
    dow = F.pmod(F.dayofweek("current_time") + F.lit(5), F.lit(7))
    code = F.col("weather_code")
    df = (
        df.withColumn("hour_of_day", hour)
        .withColumn("day_of_week", dow)
        .withColumn("is_weekend", dow.isin(5, 6))
        .withColumn("hour_sin", F.sin(F.lit(2.0 * 3.141592653589793) * hour / 24.0))
        .withColumn("hour_cos", F.cos(F.lit(2.0 * 3.141592653589793) * hour / 24.0))
        .withColumn(
            "weather_condition",
            F.when(code == 0, "clear")
            .when(code.isin(1, 2, 3), "cloudy")
            .when(code.isin(45, 48), "fog")
            .when(code.between(51, 67), "drizzle_or_rain")
            .when(code.between(71, 77), "snow")
            .when(code.between(80, 82), "rain_showers")
            .when(code.isin(85, 86), "snow_showers")
            .when(code.between(95, 99), "thunderstorm")
            .otherwise("unknown"),
        )
        .withColumn("is_raining", F.col("rain") > 0)
        .withColumn("has_precipitation", F.col("precipitation") > 0)
        .withColumn(
            "temperature_humidity_interaction",
            F.col("temperature_2m") * F.col("relative_humidity_2m") / 100.0,
        )
        .withColumn("rain_wind_interaction", F.col("rain") * F.col("wind_speed_10m"))
        .withColumn(
            "precipitation_wind_interaction",
            F.col("precipitation") * F.col("wind_speed_10m"),
        )
        .withColumn(
            "weather_observation_age_seconds",
            F.col("fetched_ts").cast("double") - F.col("current_time").cast("double"),
        )
    )

    code_bad = ~F.col("weather_code").isin(*WMO)

    def out(n, lo, hi):
        return (F.col(n) < lo) | (F.col(n) > hi)

    rules = (
        common_rules("weather", data_mode)
        + [(f"MISSING_{n.upper()}", F.col(n).isNull()) for n in ["current_time", *CURRENT]]
        + [
            ("LATITUDE_OUT_OF_RANGE", out("latitude", -90, 90)),
            ("LONGITUDE_OUT_OF_RANGE", out("longitude", -180, 180)),
            ("TEMPERATURE_OUT_OF_RANGE", out("temperature_2m", -90, 60)),
            ("HUMIDITY_OUT_OF_RANGE", out("relative_humidity_2m", 0, 100)),
            ("NEGATIVE_PRECIPITATION", F.col("precipitation") < 0),
            ("NEGATIVE_RAIN", F.col("rain") < 0),
            ("NEGATIVE_WIND_SPEED", F.col("wind_speed_10m") < 0),
            ("INVALID_WMO_CODE", code_bad),
            ("INVALID_CURRENT_INTERVAL", F.col("current_interval") <= 0),
            ("INVALID_SIZE_BYTES", F.col("size_bytes") <= 0),
            ("OBSERVATION_AFTER_FETCH", F.col("current_time") > F.col("fetched_ts")),
        ]
    )
    for name, unit in {
        "temperature_2m": "°C",
        "relative_humidity_2m": "%",
        "precipitation": "mm",
        "rain": "mm",
        "wind_speed_10m": "km/h",
    }.items():
        rules.append(
            (
                "UNSUPPORTED_UNIT_" + name.upper(),
                F.col(name + "_unit").isNotNull() & (F.col(name + "_unit") != unit),
            )
        )
    payload = [
        "dataset_id",
        "location_id",
        "mapping_version",
        "data_mode",
        "scheduled_ts",
        *TOP,
        "current_time",
        "current_interval",
        *CURRENT,
    ]
    return validate_and_dedup(df, rules, payload)
