"""Pure, testable DataFrame transformations.

Each function takes a DataFrame and returns a new DataFrame. Keeping the
transformation logic free of I/O makes it unit-testable with a local
SparkSession and reusable across both the streaming and batch entrypoints.
"""
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import StringType

from .schema import VIEWING_EVENT_SCHEMA


def parse_events(raw: DataFrame) -> DataFrame:
    """Parse Kafka records (a ``value`` column of JSON bytes) into typed columns.

    The raw stream from Kafka exposes ``key``/``value`` as binary. We cast the
    value to a string, apply the explicit event schema, and flatten it.
    """
    return (
        raw
        .select(F.col("value").cast(StringType()).alias("json"))
        .select(F.from_json("json", VIEWING_EVENT_SCHEMA).alias("e"))
        .select("e.*")
    )


def enrich_events(df: DataFrame) -> DataFrame:
    """Add derived columns used downstream for partitioning and analytics."""
    return (
        df
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("watch_minutes", F.round(F.col("watch_seconds") / 60, 2))
        # A "meaningful view" filters out incidental autoplay/preview blips.
        .withColumn("is_meaningful_view", F.col("watch_seconds") >= 120)
    )


def aggregate_watch_time(df: DataFrame) -> DataFrame:
    """Aggregate total watch time and view counts per title and date."""
    return (
        df
        .groupBy("title_id", "event_date")
        .agg(
            F.sum("watch_seconds").alias("total_watch_seconds"),
            F.count("*").alias("event_count"),
            F.sum(F.col("is_meaningful_view").cast("int")).alias("meaningful_views"),
            F.countDistinct("user_id").alias("unique_viewers"),
        )
        .orderBy(F.desc("total_watch_seconds"))
    )
