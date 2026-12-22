# Real-Time E-Commerce Order Pipeline

Streaming order pipeline: simulated orders go through Kafka-compatible Redpanda into PySpark Structured Streaming, land as bronze/silver Parquet, are maintained by Airflow (quality checks, compaction, gold aggregates), and queried with DuckDB. Everything runs locally with Docker Compose.

> Work in progress. The original pandas batch version is on the `legacy-batch` branch.

## Architecture

producer (Python) -> Redpanda (orders.raw, orders.dlq) -> Spark Structured Streaming -> bronze / silver Parquet -> Airflow (quality checks -> compaction -> gold) -> DuckDB

## Run it

    docker compose up --build

- Redpanda Console: http://localhost:8080
- Airflow: http://localhost:8081 (login printed in `docker compose logs airflow`)

## Measured so far (local, simulated data)

- Compaction: 1,145 small Parquet files merged into 21 (98% fewer)
- Grouped revenue query: 0.197 s before, 0.014 s after (median of 3 runs)

More benchmarks, failure tests, and design decisions coming.
