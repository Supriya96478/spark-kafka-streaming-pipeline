"""Schema for incoming viewing events."""
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, TimestampType,
)

# Schema for a single viewing event as published to the Kafka topic.
# Defining the schema explicitly (rather than inferring it) keeps the
# streaming job stable when upstream producers add or reorder fields.
VIEWING_EVENT_SCHEMA = StructType([
    StructField("user_id", StringType(), nullable=False),
    StructField("title_id", StringType(), nullable=False),
    StructField("event_ts", TimestampType(), nullable=False),
    StructField("watch_seconds", LongType(), nullable=False),
    StructField("device", StringType(), nullable=True),
    StructField("country", StringType(), nullable=True),
])
