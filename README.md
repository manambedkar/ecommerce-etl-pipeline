# Real-Time E-Commerce Order Pipeline

![CI](https://github.com/manambedkar/ecommerce-etl-pipeline-to-share/actions/workflows/ci.yml/badge.svg)

A streaming order pipeline that runs locally with one `docker compose up`. Simulated orders (with duplicates, late events, null fields and malformed records) flow through Kafka-compatible Redpanda into PySpark Structured Streaming, land as bronze/silver Parquet, are maintained by Airflow (quality checks, compaction, gold aggregates), and are queried with DuckDB.

The original pandas batch version lives on the `legacy-batch` branch.

## Architecture

```mermaid
flowchart LR
  P[Producer] --> K[(Redpanda<br/>orders.raw)]
  K --> S[Spark Structured<br/>Streaming]
  S --> B[Bronze Parquet<br/>raw events]
  S --> V[Silver Parquet<br/>validated, deduped]
  S --> D[(orders.dlq<br/>rejected records)]
  V --> A[Airflow: quality checks,<br/>compaction, gold]
  A --> G[Gold Parquet]
  G --> Q[DuckDB queries]
```

## Run it

    docker compose up --build

- Redpanda Console: http://localhost:8080
- Airflow: http://localhost:8081 (login printed by `docker compose logs airflow | grep -i password`)
- Tests: `pip install -r requirements-dev.txt && pytest`

Needs Docker with about 10 GB of memory.

## What the input looks like

The producer sends bad data on purpose. The record below, shown in Redpanda Console, is truncated JSON (`{"order_id": "2`). Spark does not crash on it or drop it silently. It routes the record to `orders.dlq` with the reason `parse_error`.

![Truncated record in Redpanda Console](docs/redpanda-malformed-record.png)

## Measured results (local, simulated data)

**Failure recovery.** 60,000 events were sent; Spark was killed with SIGKILL 75 seconds into the stream, then restarted. After it caught up:

| Check | Expected | Actual |
|---|---|---|
| Bronze rows | 60,000 | 60,000 |
| Silver rows | 55,947 | 55,947 |
| Silver distinct order_ids | 55,947 | 55,947 |
| Dead-letter messages | 2,255 | 2,255 |

Expected values come from the producer's own event counts (53,047 valid, 2,900 late, 1,798 duplicate, 1,162 null field, 1,093 malformed). 1,798 duplicates were sent and none reached silver.

**Compaction.** 1,145 small Parquet files merged into 21 (98% fewer). A grouped revenue query dropped from 0.197 s to 0.014 s (median of 3 runs).

## Design decisions

- **Redpanda instead of Kafka + ZooKeeper.** Same Kafka API, much lighter on a laptop.
- **Parse everything as strings, then validate and cast.** A wrong type (for example `"N/A"` as an amount) would otherwise null out a whole record silently. Each rejected record goes to `orders.dlq` with a reason: `parse_error`, `missing_field`, `bad_amount` or `bad_timestamp`.
- **Bronze keeps raw messages untouched** so silver can always be rebuilt.
- **Watermark of 2 hours with `dropDuplicatesWithinWatermark`.** The producer sends late events up to 60 minutes behind, so 2 hours keeps them while bounding dedupe state. Trade-off: a duplicate arriving after the watermark would not be caught.
- **Silver partitioned by date and category** to match how it is queried. Trade-off: 10-second micro-batches create many small files, which is why compaction exists.
- **Compaction writes a copy.** Deleting Spark's files would corrupt its `_spark_metadata` commit log. Lakehouse formats such as Delta or Iceberg compact in place; this project does not use them.
- **Quality checks gate compaction and gold.** Duplicate IDs, non-positive amounts, null required fields or stale data fail the run, and failures trigger a retry then write an alert.
- **Only files untouched for 60 seconds are read** by maintenance jobs, to avoid half-written files.

## Limitations (what this does not claim)

- Spark runs in local mode inside one container. This is a single-node setup, not a cluster.
- The failure test is one run with one kill point. Spark's Parquet output is checkpointed and exactly-once, but its Kafka output (the dead-letter topic) is at-least-once by design.
- A kill at a different moment could leave an uncommitted file in a partition. Maintenance jobs read files with a plain file search and do not consult Spark's commit log.
- Throughput and end-to-end latency are not benchmarked yet. The producer's 200 events/second is a configured rate, not a measured limit.
