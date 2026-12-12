# Transaction Data Engineering Platform

A local transaction data pipeline for streaming ingestion, validation,
partitioned lake storage and PostgreSQL analytics. Kafka and Spark handle event
processing, while Airflow orchestrates warehouse loading, SQL transformations,
customer feature generation and data quality checks.

## Architecture

```text
Python producer -> Kafka -> Spark Structured Streaming
                              |-- Bronze: raw JSON + Kafka metadata
                              |-- Quarantine: invalid JSON + error reasons
                              `-- Silver: validated Parquet
                                         |
                                  Airflow warehouse DAG
                                         |
                         PostgreSQL raw -> core -> features -> DQ
```

Stack: Python, SQL, Kafka 4.2.1, Spark 4.0.3, Airflow 2.9.3, PostgreSQL 16.6,
Parquet/PyArrow and Docker Compose.

## Setup

Requirements: Docker Desktop with its Linux engine running, approximately 8 GB
available to Docker, Python 3.10+, and internet for initial image/package downloads.
Allow roughly 15-20 GB free host disk for initial image builds and runtime data,
and leave host RAM headroom for Windows and other applications.
Host commands need only Python's standard library; dependencies run in Docker.

From this repository's root:

```bash
python scripts/manage.py up
python scripts/manage.py test
python scripts/manage.py e2e
python scripts/manage.py benchmark
python scripts/manage.py status
python scripts/manage.py down
```

On Windows, use `py` instead of `python` if needed. Make targets with the same
names are optional. `down` preserves volumes. Do not run smoke tests or benchmarks concurrently:
they explicitly reset only this project's demonstration warehouse.

Compose uses the project name `transaction-de` with dedicated network and volumes.
Default localhost ports: Kafka 19092, PostgreSQL 55433,
Airflow http://localhost:8086. Override ports using `.env.example` copied to `.env`.
The local database is `transaction_de`, user `de_user`, password `de_local_password`.
These credentials are for local use only. Airflow prints generated admin credentials:

```bash
docker compose --env-file .env.example -f infra/docker-compose.yml logs airflow
```

## UI Demo Preparation

After the initial setup, prepare the UI walkthrough with one command from the repository root:

```bash
python scripts/manage.py demo-up
```

This starts Kafka/PostgreSQL/Airflow, creates `transaction_events` if missing,
and starts or reuses `de-live-stream` with Spark UI at http://localhost:4040.
Airflow is at http://localhost:8086 by default. Keep Spark running while viewing
its UI; startup can take a few seconds. Existing events, lake files and warehouse
rows are retained. This does not restart Docker or run tests/benchmarks.
Do not run another Spark process on the same default checkpoint concurrently.
Stop the demo stream afterwards with `docker stop de-live-stream`.

## Data Flow

- The producer emits deterministic synthetic JSON with transaction/event/user/account
  IDs, decimal amounts, currency, channel, status and UTC event timestamps. It waits
  for Kafka delivery acknowledgements and reports delivery failures.
- Spark preserves every payload and Kafka topic/partition/offset in Bronze. Valid
  events go to Silver Parquet; invalid events retain their payload and validation
  reasons in Quarantine. Outputs are partitioned by timestamp; checkpoints track
  streaming progress. Invalid timestamps use nonthrowing parsing.
- One Airflow DAG orders discovery, raw loading, core transformation, feature
  building, quality checks and a row-count summary. The smoke test runs actual DAG
  tasks via `airflow dags test`, then checks all six task states in Airflow metadata.
  The hourly schedule is initially paused and is not needed for the smoke test.
- The loader commits each Parquet file's raw rows and SHA-256 file manifest in the
  same PostgreSQL transaction. Unchanged files are skipped on rerun; a changed
  previously loaded path fails. SQL deduplicates event IDs into core using
  `ROW_NUMBER` and `ON CONFLICT`.
- Customer features include transaction counts, spend windows, amount statistics,
  declined/overseas counts, merchant-category diversity and withdrawal ratio.
  Windows use each user's latest event, not wall-clock time; overseas means outside
  Australia. The demo keeps one currency per user; currency conversion is not included.

## Functional Verification

Smoke input: **100 unique valid events, 12 invalid events and 5 duplicate events**.
Observed results from the Docker smoke test on 2026-12-11:

| Check | Verified result |
| --- | ---: |
| Kafka acknowledgements / Bronze payloads | 117 |
| Silver Parquet rows / PostgreSQL raw rows | 105 |
| Quarantine records with error reasons | 12 |
| Unique core transactions | 100 |
| Customer feature rows | 20 |
| Raw rows loaded on the second DAG run | 0 |

The smoke test compares exact payload multiplicities, reads Parquet, reconciles
warehouse fields and every feature value against a Python reference, and verifies
that a second DAG run leaves raw/core counts unchanged. It also injects a negative
feature count, confirms DQ rejects it, and rolls back that injection.

**11 unit tests passed inside the Airflow container. The end-to-end smoke test
passed**, including all six Airflow tasks on both DAG runs and five SQL DQ checks.
See [verification.json](reports/verification.json), which records `complete: true`.

## Local Benchmark

The optional `benchmark` command repeats the same verified fixture three times
sequentially and writes raw wall times and medians to `reports/benchmarks.json`.
It measures the whole functional run (including Spark startup, polling, validation
and two DAG runs), first DAG time and safe-rerun DAG time. Images must already be
built. Later runs may benefit from warm caches. This small local measurement is
not a throughput/load test or evidence of production capacity. No measured result
is claimed until the report has `complete: true`.

All three measured runs passed on 2026-12-11. Docker Desktop 28.4.0 exposed 16
logical CPUs and about 7.44 GiB RAM. Spark used `local[2]` with a 512 MiB driver;
Kafka used a 512 MiB maximum heap and Airflow one web worker.

| Measured scope | Median of 3 runs |
| --- | ---: |
| Full verified run, including startup and both DAG runs | 67.82 s |
| First warehouse DAG, including Airflow CLI/task overhead | 9.02 s |
| Rerun DAG, skipping all 6 already-loaded Parquet files | 8.43 s |

Each run used 117 messages and produced the same verified counts above. These
are elapsed times, not SQL-only timings, optimization gains or production SLAs.
Raw runs and medians: [benchmarks.json](reports/benchmarks.json).

## Layout and Limits

`producer/` contains the Kafka fixture producer. `pipelines/` contains Spark,
Airflow, PostgreSQL SQL and DQ code. `scripts/` provides commands and reconciliation.
`tests/` covers event validation, deterministic fixtures, feature calculations,
data quality checks and UI demo preparation.

This is a local single-broker, Spark `local[2]`, Airflow SQLite/SequentialExecutor
demo, not a production deployment. Three streaming outputs are written separately:
failures between writes can duplicate files on replay, so this is **not end-to-end
exactly once**. Warehouse event-ID deduplication and file-load tracking address
safe warehouse reruns. Conflicting versions of an event, schema evolution and
unbounded lake discovery are outside scope.
