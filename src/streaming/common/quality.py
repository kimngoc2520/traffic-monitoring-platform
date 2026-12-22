"""Source-independent parsing, validation and deduplication (reused by Camera)."""
from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import StructField, StructType

from src.streaming.schema.common_schema import METADATA_SCHEMA

REQUIRED_METADATA = [
    "event_id", "dataset_id", "location_id", "mapping_version", "data_mode",
    "scheduled_ts", "fetched_ts", "raw_uri",
]


def parse_envelope(raw: DataFrame, content_schema: StructType) -> DataFrame:
    envelope = StructType([
        StructField("metadata", METADATA_SCHEMA), StructField("content", content_schema),
    ])
    return raw.withColumn("_e", F.from_json("raw_json", envelope))


def metadata_columns():
    m = F.col("_e.metadata")
    ts = {"scheduled_ts", "event_ts", "fetched_ts"}
    return [F.to_timestamp(m[n]).alias(n) if n in ts else m[n].alias(n)
            for n in ["event_id", "dataset_id", "location_id", "mapping_version",
                      "data_mode", "scheduled_ts", "event_ts", "fetched_ts", "raw_uri"]]


def common_rules(source: str, data_mode: str):
    blank = lambda n: F.col(n).isNull() | (F.trim(F.col(n).cast("string")) == "")
    rules = [(f"MISSING_OR_INVALID_{n.upper()}", blank(n)) for n in REQUIRED_METADATA]
    return rules + [
        ("SOURCE_MISMATCH", ~F.col("_source").eqNullSafe(source)),
        ("DATA_MODE_MISMATCH", F.col("data_mode") != data_mode),
        ("FETCH_BEFORE_SCHEDULE", F.col("fetched_ts") < F.col("scheduled_ts")),
    ]


def validate_and_dedup(df: DataFrame, rules, payload: list):
    """Return (valid, quarantine, duplicates_removed). Every input row is accounted for."""
    errors = F.array(*[F.when(cond, F.lit(name)) for name, cond in rules])
    malformed = F.col("_e.metadata").isNull()
    df = df.withColumn(
        "_errors",
        F.when(malformed, F.array(F.lit("MALFORMED_JSON")))
         .otherwise(F.filter(errors, lambda x: x.isNotNull())),
    ).withColumn("_hash", F.sha2(F.to_json(F.struct(*payload)), 256)).cache()

    has_id = F.col("event_id").isNotNull() & (F.trim("event_id") != "")
    # Rows without an ID must never be grouped together by dedup.
    no_id = df.filter(~has_id | F.col("event_id").isNull())
    with_id = df.filter(has_id)

    conflict_ids = (with_id.groupBy("event_id")
                    .agg(F.countDistinct("_hash").alias("_n"))
                    .filter("_n > 1").select("event_id"))
    # Keep every error the row already had and ADD the conflict reason.
    conflicts = with_id.join(conflict_ids, "event_id", "left_semi").withColumn(
        "_errors", F.array_union(F.col("_errors"), F.array(F.lit("EVENT_ID_CONTENT_CONFLICT"))))
    rest = with_id.join(conflict_ids, "event_id", "left_anti")

    order = Window.partitionBy("event_id").orderBy(
        F.size("_errors"), F.col("fetched_ts"), F.col("raw_uri"))
    ranked = rest.withColumn("_rn", F.row_number().over(order))
    duplicates = ranked.filter("_rn > 1").count()
    kept = ranked.filter("_rn = 1").drop("_rn")

    valid = kept.filter(F.size("_errors") == 0)
    quarantine = (kept.filter(F.size("_errors") > 0)
                  .unionByName(conflicts).unionByName(no_id))
    return valid, quarantine, duplicates
