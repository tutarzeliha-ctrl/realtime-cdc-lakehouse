# Realtime CDC Lakehouse (PostgreSQL → Debezium → Kafka → DuckDB → Parquet)

[![CI](https://github.com/tutarzeliha-ctrl/realtime-cdc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/tutarzeliha-ctrl/realtime-cdc-lakehouse/actions/workflows/ci.yml)

A local Change Data Capture (CDC) pipeline on Windows and Docker Compose.
Debezium captures `INSERT`, `UPDATE` and `DELETE` changes from a PostgreSQL `orders` table and publishes them to Kafka.
A Python consumer applies each change to DuckDB in a local transaction, records the applied Kafka offset in the same transaction, and publishes a Parquet snapshot of the table.

Since v2.1 the same topic also feeds ClickHouse, where every change is kept as a versioned row and checked against PostgreSQL (see [ClickHouse (v2.1)](#clickhouse-v21)).

This is a local portfolio project. It has been tested on a single machine with one Kafka partition and one consumer.

## Architecture

```text
PostgreSQL 16 (wal_level=logical, REPLICA IDENTITY FULL)
   │  pgoutput logical replication
   ▼
Debezium Connect 2.4  ──►  Kafka (cp-kafka 7.6.1, topic dbserver1.public.orders)
                                │  127.0.0.1:9092 (host listener)
                                ▼
                     lakehouse_consumer.py (kafka-python-ng, manual commits)
                                │
                  ┌─────────────┴─────────────┬──────────────────────┐
                  ▼                           ▼                      ▼
        lakehouse.duckdb               orders_snapshot.parquet   dead_letters.parquet
   (orders, cdc_offsets,             (temp file + os.replace)   (messages that could
    cdc_dead_letters tables)                                      not be applied)
```

## Processing guarantees

Since v2.0.4 messages are applied in batches by default: up to 100 messages, or whatever
arrived within 1 second (`BATCH_MAX_MESSAGES`, `BATCH_MAX_WAIT_MS`; `BATCH_MAX_MESSAGES=1`
restores one message at a time). For each batch, the consumer runs three steps in this order:

1. **DuckDB transaction:** apply the batch's changes to `orders` and write the last offset to `cdc_offsets.last_applied_offset`. All are committed together or rolled back together.
2. **Parquet export:** write the full `orders` table to a temporary file, then replace `orders_snapshot.parquet` with `os.replace`.
3. **Kafka commit:** commit `last offset + 1` for the processed topic-partition only.

What this gives:

- **Kafka's committed offset** decides where the consumer resumes after a restart.
- **The local offset** decides whether a message has already been applied. If the process stops after step 1 but before step 3, Kafka redelivers the message and the consumer skips it instead of applying it twice.
- **On every (re)start**, the Parquet snapshot is rebuilt from DuckDB. This covers the case where step 1 succeeded and step 2 failed: the redelivered message is skipped, and the snapshot catches up at restart.
- Delivery from Kafka is at-least-once; duplicate application is prevented by the local offset check. DuckDB, Parquet and Kafka are not updated atomically as one unit.
- **The same order changed more than once in one batch** is applied in offset order, so the last change wins (`test_same_order_in_batch.py`). DuckDB 0.10.0 raised an internal error when one transaction updated the same existing row twice; the test reproduced it, and DuckDB 2.0.1 passes it.
- **A message error in a batch** rolls the batch back; the same messages are then processed one at a time, so only the bad one is dead-lettered.
- **On every (re)start**, temporary export files left by a process that died during an export are deleted (each export uses a new, uniquely named file, so a crash would otherwise leave one behind for good).
- Each of these cases is tested by killing the consumer at that point (`test_recovery.py` offline, `bench/run_crash.py` and `bench/run_kill.py` against the live stack; see [docs/BENCHMARKS.md](docs/BENCHMARKS.md)).

### Messages that cannot be applied (dead letters)

Errors are split into two kinds:

| Kind | Examples | What the consumer does |
|---|---|---|
| **Message error** (`ValueError`, including JSON and UTF-8 decode errors) | amount that is not valid base64, unknown `op`, missing fields, invalid JSON | Rolls back any partial write, stores the message in `cdc_dead_letters` (topic, partition, offset, order id if readable, raw value, error type and message, UTC time) and advances the offset **in the same transaction**, then commits Kafka. The next message is processed. |
| **System error** (anything else) | DuckDB I/O error, locked file, Kafka commit failure | Nothing is committed; the error is raised and the message is retried. These errors are not dead-lettered: the message is fine, and skipping it would lose a valid change and break the order of changes. |

The primary key `(topic, partition_id, kafka_offset)` and `INSERT OR IGNORE` mean a replayed message never creates a second row. The table is exported to `dead_letters.parquet` after each new dead letter and on every start, so Airflow can read it while the consumer holds the DuckDB lock.

### Change semantics

| Debezium `op` | Effect in DuckDB / Parquet |
|---|---|
| `r` (snapshot), `c` (insert) | Upsert the row |
| `u` (update) | Upsert the row; the original `created_at` is kept |
| `d` (delete) | Soft delete: `status = 'DELETED'`, `is_deleted = TRUE`, last known values kept |

### Decimal handling

The connector uses `decimal.handling.mode = precise`. Debezium then sends `amount` as base64-encoded big-endian bytes. `decode_precise_decimal` always decodes strings as base64 and returns a `Decimal`, never a float.
The scale is fixed at `3`, matching `NUMERIC(12, 3)` in `init.sql`.

## Project structure

```text
realtime-cdc-lakehouse/
├── docker-compose.yml          # Zookeeper, Kafka, PostgreSQL 16, Debezium Connect 2.4, Airflow, ClickHouse 25.8
├── init.sql                    # Source table, REPLICA IDENTITY FULL, one seed row, heartbeat table
├── postgres-connector.json     # Debezium PostgreSQL connector configuration (with a 60 s heartbeat)
├── lakehouse_consumer.py       # Consumer, decimal decoder, DuckDB state, Parquet export
├── test_lakehouse_consumer.py  # Unit and failure-scenario tests (pytest)
├── test_connector_config.py    # Guards for the heartbeat settings
├── test_bench.py               # Benchmark hook, summaries, bench table (v2.0)
├── bench/                      # Load generator, drain and steady-rate tests, results (v2.0)
├── check_kafka.py              # Debug helper: prints the first 10 topic messages
├── requirements.txt
├── analytics/                  # dbt project on top of the Parquet snapshot (see analytics/README.md)
├── orchestration/              # Airflow DAGs and health checks (see orchestration/README.md)
├── clickhouse/                 # ClickHouse tables, demos, backfill and reconciliation SQL (v2.1)
├── .env.example                # Optional Slack webhook for alerts
├── docs/VERIFICATION.md        # Live verification record
├── docs/METRICS.md             # Business definitions for order status and metrics
├── docs/CLICKHOUSE.md          # ClickHouse steps 1-5: commands and results
├── docs/RUNBOOK.md             # What to do when an Airflow check fails (including dead letters)
└── PROJECT_STATUS.md
```

## Analytics layer

The `analytics/` folder contains a dbt project (dbt-duckdb) that reads `orders_snapshot.parquet` and builds:

- `fct_orders`: one row per order with its current business status (pending, successful, cancelled)
- `fct_order_status_daily`: one row per order per day with the status at the end of the day, recorded with a dbt snapshot

 It has its own virtual environment and its own DuckDB file, so it can run while the consumer is running. Setup and tests: [analytics/README.md](analytics/README.md).

## Orchestration and monitoring

The `orchestration/` folder adds Airflow (one container, local development setup):

- `cdc_freshness_check` runs every 5 minutes. It fails when the consumer has stopped (unprocessed messages in Kafka and no snapshot published for 10 minutes), when the Debezium connector is not running, when a message was dead-lettered in the last 15 minutes, or when PostgreSQL's replication slot keeps more WAL than a limit (default 1024 MB). A quiet period without orders does not trigger it.
- `daily_analytics` runs once a day: connector and freshness gates → `dbt build` → reconciliation of PostgreSQL with the snapshot. When either gate fails, dbt does not run.
- Failures are logged. Sending them to Slack is implemented (optional webhook in `.env`) but has not been tested against a real webhook. [docs/RUNBOOK.md](docs/RUNBOOK.md) lists what to do for each alert.

Setup and design: [orchestration/README.md](orchestration/README.md).

## Performance and recovery (v2.0)

The v2.0 series measures the consumer under load, then changes it. Load goes into a
separate table, `public.bench_orders`, with its own topic, so the real `orders` pipeline
is never touched. Method, commands and every result: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

Baseline (v2.0.1, one message at a time, Windows laptop): **45 messages per second** at
1,000 rows (median of 3 runs). At 1,000 rows most of the time goes to the DuckDB
transaction; at 28,000 rows the Parquet export takes 56%, because every message rewrites
the whole table (about 1 ms more per 1,000 rows).

Micro-batching (v2.0.2, off by default): one DuckDB transaction, one export and one Kafka
commit per batch. On 28,602 messages, throughput rose from 24.6 to 160.6 msg/s with batches
of 100 and to 211.0 msg/s with batches of 500. At 20 rows per second, a 1-second batch window
added about 1 s to the median end-to-end latency. A message error in a batch falls back to one
message at a time, so the bad one is dead-lettered and the others are applied.

Backpressure (v2.0.3): at 100 rows per second, above the one-at-a-time capacity, the backlog
built up in Kafka (lag up to 1,844 messages, back to 0 in 38 s) while the consumer's memory
stayed between 47 and 65 MB; with batches of 100 the lag never passed 150. Both runs were
checked row by row against PostgreSQL: 6,000 of 6,000 rows, none missing, extra or changed.

Crash recovery (v2.0.4): the consumer was killed at each of the four points of a batch
(inside the DuckDB transaction, after its commit, during the export, after the export) and
five more times at random moments under load. Every crash left the state the design
predicted, and every restart ended with all rows present once. The tests found one defect:
a crash during the export left the temporary file behind for good; the consumer now removes
such files at start-up. After these tests, batching became the default.

## ClickHouse (v2.1)

v2.1 adds ClickHouse 25.8 next to DuckDB, fed from the same Kafka topic. Nothing reads from it yet: dbt and Airflow still use DuckDB. Every step, command and result: [docs/CLICKHOUSE.md](docs/CLICKHOUSE.md).

- **Table design:** `orders_cdc` is a `ReplacingMergeTree` with the Kafka offset as the version and an `is_deleted` flag. Each change is inserted as a new row; reads use `FINAL` (view `orders_current`), because ClickHouse merges versions in the background at a time of its own choosing. In two demos a plain `SELECT` returned every version (3 and 5 rows), while `FINAL` and `argMax` returned only the latest state. Delete rows stay after `OPTIMIZE ... FINAL` and keep an older message from bringing a deleted order back.
- **Ingestion:** a Kafka engine table and a materialized view read the topic with their own consumer group and decode the Debezium envelope, including the base64 decimal amount. A live insert, two updates and a delete of order 901 left it hidden; order 902 stayed with amount 99.9.
- **Backfill:** orders that Kafka no longer holds are loaded from the Parquet snapshot at version 0, and only if ClickHouse has never seen them, so a Kafka change always wins and a second run adds nothing. Live run: 7 rows added, live orders 1 → 7, a second run left 7.
- **Reconciliation:** `clickhouse/reconcile.sql` reads PostgreSQL directly (`postgresql()` table function) and joins it to ClickHouse on `order_id`. Live run: 7 orders on both sides, none missing, no differences in status, amount or customer name: PASS. It was first run on data with three planted errors and found all three.

## Continuous integration

Every push to `main` and every pull request runs two jobs on GitHub Actions (Ubuntu, Python 3.12):

- **Consumer and check tests:** `pytest` on the consumer and on the orchestration check functions.
- **Lint and format:** `ruff check` and `ruff format --check`; a formatting-only commit is listed in `.git-blame-ignore-revs`, so `git blame` skips it.
- **dbt build on sample data:** all models, the snapshot and the data tests on `analytics/sample_data`.

Not covered by CI: the live pipeline (PostgreSQL, Debezium, Kafka), the ClickHouse SQL and the Airflow DAGs, which need the Docker Compose stack. The Airflow DAG structure test is skipped because Airflow is not installed in CI. These parts are verified by hand; see [docs/VERIFICATION.md](docs/VERIFICATION.md).

## Requirements

- Windows with PowerShell, Docker Desktop (Docker Compose v2)
- Python 3.12

Tested dependency versions are pinned in `requirements.txt` (`kafka-python-ng 2.2.3`, `duckdb 2.0.1`, `pyarrow 15.0.0`, `pytest 8.0.0`, and `psutil 6.1.1` for the memory readings of the benchmarks).

## Setup

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
docker compose up -d
docker compose ps        # all services should be running / healthy
```

Register the Debezium connector:

```powershell
curl.exe -s -X POST -H "Content-Type: application/json" --data-binary "@postgres-connector.json" http://localhost:8083/connectors
curl.exe -s http://localhost:8083/connectors/orders-cdc-connector/status
```

The status response should show `"state":"RUNNING"` for the connector and its task. Right after registering, the task list can be empty (`"tasks":[]`) for a few seconds; run the status command again.

### Heartbeat

The connector writes one row to `public.debezium_heartbeat` every 60 seconds (`heartbeat.interval.ms`, `heartbeat.action.query`). Debezium captures that table next to `orders`, so it always has a recent change to confirm, and PostgreSQL can release the WAL it keeps for the replication slot even when no orders arrive. Heartbeat changes go to their own topic; the consumer reads only `dbserver1.public.orders`.

**Upgrading an existing installation (before v1.6):** `init.sql` runs only on an empty database volume, so create the table once, then update the running connector:

```powershell
docker compose exec -T postgres psql -U app_user -d app_db -c "CREATE TABLE IF NOT EXISTS public.debezium_heartbeat (id INT PRIMARY KEY, beat_at TIMESTAMPTZ NOT NULL);"
$cfg = (Get-Content postgres-connector.json -Raw | ConvertFrom-Json).config | ConvertTo-Json
Invoke-RestMethod -Method Put -Uri http://localhost:8083/connectors/orders-cdc-connector/config -ContentType "application/json" -Body $cfg
```

Create the table first: otherwise the heartbeat query fails. After a minute or two, `SELECT * FROM public.debezium_heartbeat;` shows one row whose `beat_at` moves forward every minute.

The database password in `docker-compose.yml` and `postgres-connector.json` is a local-only development value. Do not reuse it elsewhere.

## Run

```powershell
pytest -v
python .\lakehouse_consumer.py
```

Each new terminal needs the virtual environment again (`.\venv\Scripts\Activate.ps1`). Without it, Python may load an older `kafka-python` from the system installation (see Troubleshooting).

Stop the consumer with `Ctrl + C`. A `Fetch to node 1 failed: Cancelled` log line during shutdown is expected: an in-flight fetch is cancelled, followed by `shutting down cleanly`.

## Live verification

With the consumer running, use a second terminal:

```powershell
docker compose exec -T postgres psql -U app_user -d app_db -c "INSERT INTO public.orders (order_id, customer_name, amount, status) VALUES (201, 'Live Test', 150.250, 'CREATED');"
docker compose exec -T postgres psql -U app_user -d app_db -c "UPDATE public.orders SET amount = 210.750, status = 'PAID' WHERE order_id = 201;"
docker compose exec -T postgres psql -U app_user -d app_db -c "DELETE FROM public.orders WHERE order_id = 201;"
```

Stop the consumer (DuckDB allows only one process to open the file while the consumer holds it), then inspect DuckDB and Parquet:

```powershell
@'
import duckdb
con = duckdb.connect("lakehouse.duckdb", read_only=True)
print("orders :", con.execute("SELECT order_id, amount, status, is_deleted FROM orders ORDER BY order_id").fetchall())
print("offsets:", con.execute("SELECT topic, partition_id, last_applied_offset FROM cdc_offsets").fetchall())
print("parquet:", con.execute("SELECT order_id, amount, status, is_deleted FROM read_parquet('orders_snapshot.parquet') ORDER BY order_id").fetchall())
'@ | python -
```

Recorded results, including a forced replay test, are in [docs/VERIFICATION.md](docs/VERIFICATION.md).

## Rebuilding the local state

Deleting `lakehouse.duckdb` alone is **not** enough. The consumer group keeps its committed offset in Kafka, so a fresh DuckDB file would start from that offset and miss earlier changes.

To rebuild DuckDB from the Kafka topic:

```powershell
# 1. Stop the consumer (Ctrl + C)
# 2. Move the old files aside
Rename-Item lakehouse.duckdb lakehouse.old.duckdb
Rename-Item lakehouse.duckdb.wal lakehouse.old.duckdb.wal -ErrorAction SilentlyContinue
# 3. Rewind the consumer group (the consumer must be stopped)
docker compose exec -T kafka kafka-consumer-groups --bootstrap-server 127.0.0.1:9092 --group lakehouse-cdc-consumer-v1 --topic dbserver1.public.orders --reset-offsets --to-earliest --execute
# 4. Start the consumer again
python .\lakehouse_consumer.py
```

This only works while the topic still holds the full history. Kafka's default retention is 7 days; this project does not change it, and a rebuild after that period has not been tested.

## Troubleshooting

| Symptom | Cause | Action |
|---|---|---|
| `Binder Error: Referenced column "updated_at" not found`, retried every 3 s | `lakehouse.duckdb` was created by an older consumer version with a different schema | Rebuild the local state (section above) |
| `ModuleNotFoundError: No module named 'kafka.vendor.six.moves'` | `kafka-python 2.0.2` is installed, or the terminal is not using the project's virtual environment | Activate `venv`; if the error remains, `pip install -r requirements.txt` (uses `kafka-python-ng`) |
| Inspection script cannot open `lakehouse.duckdb` | The consumer still holds the file | Stop the consumer first |
| Consumer connects but receives nothing | Connector not registered or not running | Check the connector status endpoint |
| `[WARNING] Dead-lettered message … offset=N` | The message at offset N could not be applied | See docs/RUNBOOK.md, "Dead-lettered message" |
| `replication_slot_wal_is_bounded` red while Connect is running | The slot is active but PostgreSQL has not released the WAL yet | See docs/RUNBOOK.md, "Replication slot … retains N MB of WAL" |

## Known limitations

- **Tested scope:** one machine, one Kafka partition, one consumer instance. Rebalancing with several consumers has not been tested.
- **Dead letters are not replayed automatically:** a dead-lettered message stays in `cdc_dead_letters` until someone fixes the cause and re-applies the change; there is no replay tool. Until then, the affected order is missing from `orders` (or keeps its earlier state).
- **Error classification is by exception type:** every `ValueError` is treated as a message error. A system failure that surfaces as `ValueError` would be dead-lettered instead of retried; none was found in the tests with DuckDB 0.10.0 or 2.0.1, but this is not guaranteed for future library versions.
- **No schema migration:** `CREATE TABLE IF NOT EXISTS` does not change an existing table. A schema change requires a rebuild.
- **Fixed decimal scale:** the scale (`3`) is not read from the Debezium message schema.
- **Snapshot cost:** the full table is rewritten to Parquet after every batch, so export time grows with table size.
- **WAL release takes a few minutes:** with the 60-second heartbeat, PostgreSQL released 16 MB of retained WAL 4–6 minutes after Debezium reconnected (docs/VERIFICATION.md, section 13). Tested once, on one database with one slot; a database with heavy write traffic was not tested.
- **DuckDB upgrade (0.10.0 → 2.0.1):** checked with the offline test suite; opening a state file written by 0.10.0 with 2.0.1 was not checked against the live stack. If it fails, rebuild the local state (see "Rebuilding the local state").
- **ClickHouse (v2.1):** run on 7 orders, one partition and one machine; the SQL is applied by hand; `created_at` is not reconciled; `FINAL` was checked for correctness, not speed; there is no cutover yet.
- **Durability:** `os.replace` swaps the file atomically, but the file is not fsynced; a power loss is not covered.
- **Timestamps:** `updated_at` stores Debezium's event `ts_ms` (connector processing time, epoch milliseconds as text), not the source commit time.
- **OneDrive:** the project was run inside a OneDrive-synced folder. Sync locking was not observed but has not been tested deliberately.
