"""Composite join key (agreed design). It is a KEY, not a Silver column: Silver keeps the
five parts and Gold builds the key when it joins TomTom, Weather and Camera."""
from pyspark.sql import functions as F

JOIN_KEY_PARTS = ["data_mode", "dataset_id", "mapping_version", "location_id", "scheduled_ts"]


def with_join_key(df, name="join_key"):
    return df.withColumn(name, F.concat_ws("|", *[F.col(c).cast("string") for c in JOIN_KEY_PARTS]))
