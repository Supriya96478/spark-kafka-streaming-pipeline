from datetime import datetime

from src.schema import VIEWING_EVENT_SCHEMA
from src.transformations import enrich_events, aggregate_watch_time


def _events(spark):
    rows = [
        ("u-1", "t-1", datetime(2026, 1, 12, 20, 0, 0), 1820, "tv", "US"),
        ("u-2", "t-1", datetime(2026, 1, 12, 20, 5, 0), 95, "mobile", "IN"),
        ("u-1", "t-2", datetime(2026, 1, 12, 21, 0, 0), 3420, "tv", "US"),
    ]
    return spark.createDataFrame(rows, schema=VIEWING_EVENT_SCHEMA)


def test_enrich_adds_derived_columns(spark):
    out = enrich_events(_events(spark))
    cols = set(out.columns)
    assert {"event_date", "watch_minutes", "is_meaningful_view"} <= cols


def test_meaningful_view_threshold(spark):
    out = enrich_events(_events(spark)).collect()
    flags = {r["user_id"] + "|" + r["title_id"]: r["is_meaningful_view"] for r in out}
    assert flags["u-1|t-1"] is True       # 1820s -> meaningful
    assert flags["u-2|t-1"] is False      # 95s   -> not meaningful


def test_aggregate_watch_time(spark):
    agg = aggregate_watch_time(enrich_events(_events(spark)))
    by_title = {r["title_id"]: r for r in agg.collect()}
    assert by_title["t-1"]["total_watch_seconds"] == 1915
    assert by_title["t-1"]["unique_viewers"] == 2
    assert by_title["t-1"]["meaningful_views"] == 1
    assert by_title["t-2"]["total_watch_seconds"] == 3420
