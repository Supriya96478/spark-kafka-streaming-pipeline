# Viewing-Events Streaming Pipeline

A compact, production-shaped reference pipeline that ingests viewing events from
**Kafka**, validates and transforms them with **Spark Structured Streaming**, and
writes analytics-ready aggregates to a data lake. It demonstrates the patterns I
use in production data engineering: explicit schemas, pure/testable
transformations, built-in data-quality gates, and CI.

> Built as a portfolio reference. The same transformation code runs in both a
> live `stream` mode and a local `batch` mode, so the whole thing can be run and
> tested on a laptop with no cluster.

---

## Architecture

```
 producers          ingestion           processing (Spark)             serving
┌──────────┐      ┌────────────┐   ┌──────────────────────────────┐  ┌──────────┐
│ devices  │─────▶│   Kafka    │──▶│ parse → enrich → DQ gate →    │─▶│ data lake│
│ (tv/web/ │      │  topic:    │   │ aggregate (per title / date)  │  │ (Parquet)│
│  mobile) │      │ viewing-   │   │                               │  │  ↓       │
└──────────┘      │  events    │   │ foreachBatch micro-batches    │  │ Snowflake│
                  └────────────┘   └──────────────────────────────┘  │ /Redshift│
                                                                      └──────────┘
```

Bad records are caught at the **DQ gate** before anything lands in the lake, so a
malformed upstream event fails the batch loudly instead of silently corrupting
downstream tables.

## What it demonstrates

- **Structured Streaming** from Kafka with `foreachBatch` for transactional sinks
- **Explicit schema** (`src/schema.py`) — no silent inference drift
- **Pure transformations** (`src/transformations.py`) — no I/O, fully unit-testable
- **Data-quality gates** (`src/data_quality.py`) — null, range, and uniqueness checks that fail the batch on violation
- **Tests + CI** — `pytest` suite running against a local Spark session via GitHub Actions

## Project structure

```
src/
  schema.py            # event schema
  transformations.py   # parse / enrich / aggregate (pure DataFrame functions)
  data_quality.py      # quality checks returning structured results
  streaming_job.py     # entrypoint: stream and batch modes
tests/                 # pytest suite (transformations + data quality)
config/                # pipeline_config.yaml (Kafka, sink, DQ thresholds)
data/                  # sample_events.json for the local batch demo
.github/workflows/     # CI
```

## Quickstart (local, no cluster)

```bash
pip install -r requirements.txt

# Run the pipeline against the bundled sample data
python -m src.streaming_job --mode batch
```

Expected output:

```
[DQ] PASS not_null(user_id, title_id, event_ts, watch_seconds) (failing_rows=0)
[DQ] PASS range(watch_seconds in [0, 86400]) (failing_rows=0)
+--------+----------+-------------------+-----------+----------------+--------------+
|title_id|event_date|total_watch_seconds|event_count|meaningful_views|unique_viewers|
+--------+----------+-------------------+-----------+----------------+--------------+
|t-501   |2026-01-12|4615               |3          |2               |3             |
|t-733   |2026-01-12|4020               |2          |2               |2             |
+--------+----------+-------------------+-----------+----------------+--------------+
```

## Run the tests

```bash
pip install -r requirements.txt
pytest -q
```

## Run against live Kafka

Point `config/pipeline_config.yaml` at your brokers and topic, then:

```bash
python -m src.streaming_job --mode stream
```

## Design notes

- **Why split parse / enrich / aggregate?** Each is a pure `DataFrame -> DataFrame`
  function, so business logic is unit-tested without Kafka or a cluster, and the
  identical code backs both run modes.
- **Why fail the batch on a DQ violation?** A loud failure with a checkpoint is
  recoverable; silently writing corrupt aggregates is not. The gate runs inside
  `foreachBatch` so streaming and batch share one enforcement path.
- **Why an explicit schema?** Inference is convenient until a producer reorders
  or adds a field; an explicit schema keeps the contract stable and visible.

## Tech

Python · PySpark (Structured Streaming) · Kafka · Parquet · pytest · GitHub Actions

## License

MIT — see [LICENSE](LICENSE).
