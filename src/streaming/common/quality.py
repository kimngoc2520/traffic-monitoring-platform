"""Source-independent parsing, validation and deduplication (reused by Camera)."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.streaming.schema.common_schema import METADATA_SCHEMA

REQUIRED_METADATA = [
    "event_id",
    "dataset_id",
    "location_id",
    "mapping_version",
    "data_mode",
    "scheduled_ts",
    "fetched_ts",
    "raw_uri",
]


def parse_envelope(raw: DataFrame, content_schema: StructType) -> DataFrame:
    envelope = StructType(
        [
            StructField("metadata", METADATA_SCHEMA),
            StructField("content", content_schema),
            StructField("_corrupt_record", StringType()),
        ]
    )
    return raw.withColumn("_e", F.from_json("raw_json", envelope))


def metadata_columns():
    m = F.col("_e.metadata")
    ts = {"scheduled_ts", "event_ts", "fetched_ts"}
    return [
        F.to_timestamp(m[n]).alias(n) if n in ts else m[n].alias(n)
        for n in [
            "event_id",
            "dataset_id",
            "location_id",
            "mapping_version",
            "data_mode",
            "scheduled_ts",
            "event_ts",
            "fetched_ts",
            "raw_uri",
        ]
    ]


def common_rules(source: str, data_mode: str):
    def blank(n):
        return F.col(n).isNull() | (F.trim(F.col(n).cast("string")) == "")

    rules = [(f"MISSING_OR_INVALID_{n.upper()}", blank(n)) for n in REQUIRED_METADATA]
    return rules + [
        ("SCHEMA_TYPE_MISMATCH", F.col("_e._corrupt_record").isNotNull()),
        (
            "INVALID_EVENT_TS",
            F.col("_e.metadata.event_ts").isNotNull() & F.col("event_ts").isNull(),
        ),
        ("SOURCE_MISMATCH", ~F.col("_source").eqNullSafe(source)),
        ("DATA_MODE_MISMATCH", F.col("data_mode") != data_mode),
        ("FETCH_BEFORE_SCHEDULE", F.col("fetched_ts") < F.col("scheduled_ts")),
    ]


def validate_and_dedup(df: DataFrame, rules, payload: list):
    """Return (valid, quarantine, duplicates_removed). Every input row is accounted for."""
    rules = list(rules) + [
        (
            f"NON_FINITE_{field.name.upper()}",
            F.isnan(field.name) | (F.abs(F.col(field.name)) == float("inf")),
        )
        for field in df.schema.fields
        if isinstance(field.dataType, (DoubleType, FloatType))
    ]
    errors = F.array(*[F.when(cond, F.lit(name)) for name, cond in rules])
    malformed = F.col("_e.metadata").isNull()
    df = (
        df.withColumn(
            "_errors",
            F.when(malformed, F.array(F.lit("MALFORMED_JSON"))).otherwise(
                F.filter(errors, lambda x: x.isNotNull())
            ),
        )
        .withColumn("_hash", F.sha2(F.to_json("_e"), 256))
        .cache()
    )

    has_id = F.col("event_id").isNotNull() & (F.trim("event_id") != "")
    # One group/join and one ranking window; preserve null-ID and conflicting
    # observations instead of expanding a chain of anti/semi joins per action.
    hashes = df.filter(has_id).groupBy("event_id").agg(F.countDistinct("_hash").alias("_variants"))
    ranked = df.join(hashes, "event_id", "left")
    conflict = has_id & (F.col("_variants") > 1)
    order = Window.partitionBy("event_id").orderBy(
        F.size("_errors"), F.col("fetched_ts"), F.col("raw_uri")
    )
    ranked = ranked.withColumn("_rn", F.row_number().over(order)).withColumn(
        "_errors",
        F.when(
            conflict, F.array_union("_errors", F.array(F.lit("EVENT_ID_CONTENT_CONFLICT")))
        ).otherwise(F.col("_errors")),
    )
    duplicate = has_id & (F.col("_variants") == 1) & (F.col("_rn") > 1)
    duplicates = ranked.filter(duplicate).count()
    kept = ranked.filter(~has_id | conflict | (F.col("_rn") == 1)).drop("_variants", "_rn")
    return kept.filter(F.size("_errors") == 0), kept.filter(F.size("_errors") > 0), duplicates


def quality_stats(valid, schema, warnings):
    """Full-day completeness, plausibility and uniqueness after global dedup."""
    names = [f.name for f in schema.fields]
    numeric = [
        f.name for f in schema.fields if isinstance(f.dataType, (DoubleType, IntegerType, LongType))
    ]
    aggs = [F.count(F.when(F.col(n).isNull(), 1)).alias(f"null__{n}") for n in names]
    aggs += [F.min(n).alias(f"min__{n}") for n in numeric]
    aggs += [F.max(n).alias(f"max__{n}") for n in numeric]
    aggs += [F.count(F.when(F.expr(e), 1)).alias(f"warn__{k}") for k, e in warnings.items()]
    aggs += [F.count("*").alias("_rows"), F.countDistinct("event_id").alias("_distinct_ids")]
    row = valid.agg(*aggs).first().asDict()
    rows = row["_rows"] or 0
    return {
        "completeness": {
            n: {
                "null_count": row[f"null__{n}"],
                "null_rate": row[f"null__{n}"] / rows if rows else None,
            }
            for n in names
        },
        "plausibility_ranges": {
            n: {"min": row[f"min__{n}"], "max": row[f"max__{n}"]} for n in numeric
        },
        "uniqueness": {
            "rows": rows,
            "distinct_event_ids": row["_distinct_ids"],
            "duplicate_event_ids_in_silver": rows - row["_distinct_ids"],
        },
        "warnings": {k: row[f"warn__{k}"] for k in warnings},
    }


def coverage_stats(df, locations, interval_seconds=600):
    """Coverage is diagnostic: real scheduled_ts seconds are never rewritten."""
    slotted = df.withColumn("_slot", F.floor(F.col("scheduled_ts").cast("long") / interval_seconds))
    rows = (
        slotted.groupBy("location_id")
        .agg(
            F.count("*").alias("observations"),
            F.countDistinct("_slot").alias("slots"),
            F.min("scheduled_ts").alias("first"),
            F.max("scheduled_ts").alias("last"),
        )
        .collect()
    )
    found = {r.location_id: r.asDict() for r in rows}
    full = 86400 // interval_seconds
    result = []
    for loc in sorted(set(locations) | set(found)):
        row = found.get(loc, {"observations": 0, "slots": 0, "first": None, "last": None})
        result.append(
            {
                "location_id": loc,
                "records": row["observations"],
                "observed_slots": row["slots"],
                "expected_full_day_slots": full,
                "missing_slots": max(0, full - row["slots"]),
                "duplicate_slots": row["observations"] - row["slots"],
                "partial_day_possible": row["slots"] < full,
                "first_scheduled_ts": row["first"],
                "last_scheduled_ts": row["last"],
            }
        )
    return result


def validate_output(df, schema, source, run_date, bronze_uri, mode, run_id=None):
    """Shared Parquet read-back checks; no assumption of 576 rows or second=0."""
    from functools import reduce

    from src.streaming.common.keys import JOIN_KEY_PARTS, SOURCE_KEY_PARTS

    if df.columns != schema.fieldNames() or [f.dataType for f in df.schema] != [
        f.dataType for f in schema
    ]:
        raise RuntimeError("Silver schema/type mismatch")
    required = sorted(
        {f.name for f in schema if not f.nullable}
        | {"bronze_uri", "processed_at", "processing_run_id"}
    )
    bad = reduce(lambda a, b: a | b, [F.col(n).isNull() for n in required], F.lit(False))
    bad = bad | (F.to_date("scheduled_ts") != F.lit(run_date).cast("date"))
    bad = bad | (F.col("bronze_uri") != bronze_uri) | (F.col("data_mode") != mode)
    if run_id:
        bad = bad | (F.col("processing_run_id") != run_id)
    if source == "tomtom":
        expected = F.when(
            F.col("free_flow_speed") > 0, F.col("current_speed") / F.col("free_flow_speed")
        )
        bad = bad | ~F.col("speed_ratio").eqNullSafe(expected)
    elif source == "weather":
        bad = bad | ~F.col("is_raining").eqNullSafe(F.col("rain") > 0)
    elif source == "camera":
        total = F.col("car_count") + F.col("motorcycle_count")
        total = total + F.col("bus_count") + F.col("truck_count")
        bad = bad | ~F.col("total_vehicles").eqNullSafe(total)
    stats = df.agg(
        F.count("*").alias("records"),
        F.countDistinct("event_id").alias("ids"),
        F.countDistinct(F.struct(*SOURCE_KEY_PARTS.get(source, JOIN_KEY_PARTS))).alias("keys"),
        F.count(F.when(bad, 1)).alias("bad"),
    ).first()
    if not stats.records or stats.bad or stats.records != stats.ids or stats.records != stats.keys:
        raise RuntimeError(f"Silver validation failed: {stats.asDict()}")
    return stats.records
