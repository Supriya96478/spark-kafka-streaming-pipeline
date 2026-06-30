"""Entrypoint: Kafka -> parse -> enrich -> quality gate -> aggregate -> sink.

Two run modes share the same transformation code:

  * ``stream``  reads the live Kafka topic with Structured Streaming.
  * ``batch``   reads a local JSON file (``data/sample_events.json``) so the
                pipeline can be demoed and tested without a running cluster.

Usage:
    python -m src.streaming_job --mode batch
    python -m src.streaming_job --mode stream
"""
import argparse
import sys

import yaml
from pyspark.sql import SparkSession, DataFrame

from .schema import VIEWING_EVENT_SCHEMA
from .transformations import parse_events, enrich_events, aggregate_watch_time
from .data_quality import run_quality_suite


def load_config(path: str = "config/pipeline_config.yaml") -> dict:
    with open(path) as fh:
        return yaml.safe_load(fh)


def build_session(app_name: str = "viewing-events-pipeline") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def enforce_quality(df: DataFrame, config: dict) -> None:
    """Run the quality suite; raise if any check fails so bad data never lands."""
    results = run_quality_suite(df, config)
    for r in results:
        status = "PASS" if r.passed else "FAIL"
        print(f"[DQ] {status:4} {r.check} (failing_rows={r.failing_rows})")
    failed = [r for r in results if not r.passed]
    if failed:
        raise ValueError(f"Data-quality gate failed: {[r.check for r in failed]}")


def run_batch(spark: SparkSession, config: dict) -> DataFrame:
    """Demo/local path: read sample JSON, validate, aggregate, write parquet."""
    events = (
        spark.read.schema(VIEWING_EVENT_SCHEMA)
        .json("data/sample_events.json")
    )
    enriched = enrich_events(events)
    enforce_quality(enriched, config)
    result = aggregate_watch_time(enriched)
    result.show(truncate=False)
    result.write.mode("overwrite").parquet(config["sink"]["output_path"])
    return result


def run_stream(spark: SparkSession, config: dict) -> None:
    """Production path: consume the Kafka topic with Structured Streaming."""
    kafka = config["kafka"]
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka["bootstrap_servers"])
        .option("subscribe", kafka["topic"])
        .option("startingOffsets", kafka["starting_offsets"])
        .load()
    )
    enriched = enrich_events(parse_events(raw))

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        enforce_quality(batch_df, config)
        agg = aggregate_watch_time(batch_df)
        (agg.write.mode("append")
            .parquet(config["sink"]["output_path"]))

    query = (
        enriched.writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", config["sink"]["checkpoint_path"])
        .start()
    )
    query.awaitTermination()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Viewing-events streaming pipeline")
    parser.add_argument("--mode", choices=["batch", "stream"], default="batch")
    parser.add_argument("--config", default="config/pipeline_config.yaml")
    args = parser.parse_args(argv)

    config = load_config(args.config)
    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode == "batch":
            run_batch(spark, config)
        else:
            run_stream(spark, config)
    finally:
        if args.mode == "batch":
            spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
