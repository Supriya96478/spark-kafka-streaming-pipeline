from datetime import datetime

from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, TimestampType,
)
from src.data_quality import check_not_null, check_value_range, check_unique

# A permissive schema for test inputs: the production schema forbids nulls,
# but data-quality checks exist precisely to catch upstream records that
# violate that contract, so test fixtures must be able to contain them.
NULLABLE_SCHEMA = StructType([
    StructField("user_id", StringType(), True),
    StructField("title_id", StringType(), True),
    StructField("event_ts", TimestampType(), True),
    StructField("watch_seconds", LongType(), True),
    StructField("device", StringType(), True),
    StructField("country", StringType(), True),
])


def _df(spark, rows):
    return spark.createDataFrame(rows, schema=NULLABLE_SCHEMA)


def test_not_null_passes_on_clean_data(spark):
    rows = [("u-1", "t-1", datetime(2026, 1, 1), 100, "tv", "US")]
    res = check_not_null(_df(spark, rows), ["user_id", "title_id"])
    assert res.passed and res.failing_rows == 0


def test_not_null_detects_missing(spark):
    rows = [(None, "t-1", datetime(2026, 1, 1), 100, "tv", "US")]
    res = check_not_null(_df(spark, rows), ["user_id"])
    assert not res.passed and res.failing_rows == 1


def test_value_range_flags_out_of_bounds(spark):
    rows = [
        ("u-1", "t-1", datetime(2026, 1, 1), 100, "tv", "US"),
        ("u-2", "t-1", datetime(2026, 1, 1), 999999, "tv", "US"),  # > 24h
    ]
    res = check_value_range(_df(spark, rows), "watch_seconds", 0, 86400)
    assert not res.passed and res.failing_rows == 1


def test_unique_detects_duplicates(spark):
    rows = [
        ("u-1", "t-1", datetime(2026, 1, 1), 100, "tv", "US"),
        ("u-1", "t-1", datetime(2026, 1, 1), 100, "tv", "US"),
    ]
    res = check_unique(_df(spark, rows), ["user_id", "title_id", "event_ts"])
    assert not res.passed and res.failing_rows == 1
