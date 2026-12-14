# Benchmarks (v2.0 series)

How fast the consumer applies changes today, where the time goes, and how that changes
in each v2.0 release. Every number here comes from a run on the machine named next to
it; nothing is estimated.

## What is measured

The consumer does three things for every message, in this order
(`process_single_message`):

1. a DuckDB transaction (the change and the applied offset, committed together),
2. a Parquet export of the **whole** `orders` table (temporary file, then `os.replace`),
3. a synchronous Kafka offset commit.

Step 2 writes every row of the table for every message, so its cost grows with the
table: at 1,000 rows each message writes 1,000 rows, at 10,000 rows it writes 10,000.
A throughput number is therefore only meaningful together with the table size it was
measured at.

| Test | How | Result |
|---|---|---|
| **Drain** (throughput) | Rows are inserted first; then a consumer with a new group and an empty DuckDB file processes the whole bench topic | Messages per second, from the first to the last finished message (start-up not counted) |
| **Steady rate** (latency) | The consumer is running and caught up; rows arrive at a fixed rate | End-to-end latency per message, p50 / p95 / p99: PostgreSQL commit (`source.ts_ms`) to the Kafka commit |
| **Step profile** | Recorded in both tests | Time in each of the three steps per message, and the export time per 1,000 rows of table size |

Latency is not reported for a drain: there the last message waited behind all the others,
so its latency measures the queue, not the consumer.

## Isolation from the real pipeline

- Load goes into `public.bench_orders` (same columns as `orders`), which Debezium captures
  to its own topic, `dbserver1.public.bench_orders`. The `orders` table, its topic, the
  normal consumer and the Airflow checks are not touched.
- Each run starts the normal `lakehouse_consumer.py` with its own consumer group, DuckDB
  file and Parquet file under `bench/results/<run>/`.
- Bench `order_id`s start at 9,000,000.
- Rows go through PostgreSQL, so the consumer reads real Debezium messages.

## Measurement hook

`BENCH_METRICS_PATH` set → the consumer appends one CSV row per applied message: offset,
`source.ts_ms`, Kafka timestamp, finish time, and the milliseconds spent in each step.
Unset (normal runs) → nothing is recorded. The hook only reads clocks; the steps and their
order are unchanged, and `test_bench.py` checks both cases. `KAFKA_AUTO_OFFSET_RESET`
(default `earliest`) lets the steady-rate test start at the end of the topic.

Limits of the method:

- End-to-end latency compares two clocks: the PostgreSQL container's and the host's.
  Negative latencies are counted in the summary, not dropped; they mean the clocks disagree.
- The consumer logs one INFO line per message. That cost is part of the baseline, in
  every run, before and after.
- Single machine, one partition, one consumer, Windows with Docker Desktop. Each test runs
  3 times; the median is reported.

## Setup (once)

```powershell
Get-Content bench\setup_bench_table.sql | docker compose exec -T postgres psql -U app_user -d app_db
$cfg = (Get-Content postgres-connector.json -Raw | ConvertFrom-Json).config | ConvertTo-Json
Invoke-RestMethod -Method Put -Uri http://localhost:8083/connectors/orders-cdc-connector/config -ContentType "application/json" -Body $cfg
```

The publication covers all tables (`puballtables = t`, docs/VERIFICATION.md section 13), so
the new table needs no publication change.

## Running

```powershell
python -m bench.load_generator burst --rows 1000      # fill the bench topic
python -m bench.run_drain                             # drain test
python -m bench.run_rate --rows 600 --per-second 20   # steady-rate test

# v2.0.2: the same tests with micro-batching
python -m bench.run_drain --batch-size 100 --batch-wait-ms 1000
python -m bench.run_rate --rows 600 --per-second 20 --batch-size 100 --batch-wait-ms 1000
```

Each run writes `bench/results/<time>_<kind>/` with `metrics.csv` and `summary.json`.

## Results

### v2.0.1 baseline (per-message export)

Machine: Windows 11, Intel (Family 6 Model 170), Python 3.12.0, Docker Desktop. Runs on
2026-12-15. Each row is one drain run, from an empty DuckDB file; times are per message, p50.

| Run | Messages | Throughput (msg/s) | DuckDB transaction | Parquet export | Kafka commit | Share of time (db / export / commit) |
|---|---|---|---|---|---|---|
| `000153_drain` | 1,000 | 52.5 | 10.3 ms | 4.4 ms | 3.3 ms | 57% / 24% / 18% |
| `001134_drain` | 1,000 | 34.8 | 19.7 ms | 7.4 ms | 3.7 ms | 62% / 25% / 13% |
| `001228_drain` | 1,000 | 45.0 | 10.9 ms | 4.6 ms | 3.0 ms | 61% / 25% / 15% |
| `001313_drain` | 28,000 | 24.6 | 11.5 ms | 22.7 ms | 3.0 ms | 36% / 56% / 8% |

**At 1,000 rows: 45.0 msg/s** (median of 3 runs; range 34.8–52.5). The second run was
slower in every step, DuckDB time almost doubled, with the same code and data: the
machine, not the consumer. The spread is reported instead of the best run.

Export time per message as the table grows (28,000-message run, p50 per block of 1,000 rows):

| Rows in the table | Export p50 |
|---|---|
| 1–1,000 | 4.4 ms (1,000-message runs) |
| 25,001–26,000 | 28.8 ms |
| 26,001–27,000 | 29.6 ms |
| 27,001–28,000 | 31.3 ms |

Findings:

1. **The bottleneck depends on the table size.** At 1,000 rows the DuckDB transaction takes
   57–62% of the time and the export about 25%. At 28,000 rows the export takes 56%.
   The first guess, "the export is the bottleneck", was wrong for a small table and right
   for a large one.
2. **The export grows with the table, about 1 ms per 1,000 rows,** because every message
   rewrites the whole table. The DuckDB transaction (10–11 ms) and the Kafka commit (3 ms)
   stay about the same at 1,000 and 28,000 rows.
3. **Average throughput falls from 45 to 24.6 msg/s** between 1,000 and 28,000 messages.
   The 28,000 figure is an average over a table growing from 0 to 28,000 rows, so the
   rate at the end of that run was lower than the average.

What v2.0.2 has to show: batching changes both costs. One transaction per batch pays the
fixed part of the DuckDB commit once per batch instead of once per message; one export per
batch writes the table once per batch. The per-row work (insert, offset update) stays.

### v2.0.2 micro-batching

How it works (`process_batch` in `lakehouse_consumer.py`, off by default):

- Messages are buffered per partition. A batch closes when it holds `BATCH_MAX_MESSAGES`
  messages or when its oldest message has waited `BATCH_MAX_WAIT_MS`, whichever comes
  first. The time rule means a quiet stream never waits for a full batch.
- One batch = one DuckDB transaction (all changes and the last offset), one Parquet export,
  one Kafka commit, in the same order as for one message.
- A message error anywhere in the batch rolls the batch back; the same messages are then
  processed one at a time, so the bad one is dead-lettered and the others are applied.
- A crash after the DuckDB commit and before the Kafka commit: Kafka redelivers the batch
  and the offset check skips what was already applied. `test_batch.py` covers each case.
- The buffer is flushed before the next poll, so it never holds more than
  `BATCH_MAX_MESSAGES` plus one poll's records.

The expected trade-off: throughput should rise because the fixed costs are paid once per batch, and a
message can wait up to `BATCH_MAX_WAIT_MS` before it is applied. Both are measured below.

Same machine as the baseline, 2026-12-15. The batched drains read 28,602 messages (the
baseline's 28,000 plus the rows of the first steady-rate test); both start from an empty
DuckDB file, so the table grows the same way.

**Throughput (drain)**

| Run | Batch | Messages | Transactions | Throughput (msg/s) | vs baseline | Share of time (db / export / commit) |
|---|---|---|---|---|---|---|
| `001313_drain` (v2.0.1) | 1 | 28,000 | 28,000 | 24.6 | 1× | 36% / 56% / 8% |
| `010442_drain_b100` | 100 | 28,602 | 345 | 160.6 | 6.5× | 94% / 5% / 1% |
| `010750_drain_b500` | 500 | 28,602 | 87 | 211.0 | 8.6× | 98% / 2% / 0.2% |

**End-to-end latency at 20 rows per second** (PostgreSQL commit to Kafka commit, 600 rows)

| Run | Batch | p50 | p95 | p99 | Max |
|---|---|---|---|---|---|
| `005700_rate20` | 1 | 821 ms | 978 ms | 1,046 ms | 1,139 ms |
| `011049_rate20` | 1 | 684 ms | 882 ms | 924 ms | 952 ms |
| `011139_rate20_b100` | 100 / 1,000 ms | 1,691 ms | 2,398 ms | 2,547 ms | 2,770 ms |

No negative latencies in any run: the PostgreSQL and host clocks agreed.

Findings:

1. **Throughput: 6.5× with batches of 100, 8.6× with 500.** The export and the Kafka commit,
   56% and 8% of the time before, now take 5% and 1% (batch 100).
2. **Latency: about +1 s at p50 and +1.5 s at p99** with a 1-second batch window, at 20 rows
   per second. That is the price of the throughput. Without batching the consumer itself
   takes about 18 ms per message, so most of the 0.7–0.8 s baseline latency is spent before
   the message reaches the consumer (PostgreSQL → Debezium → Kafka); that part was not
   measured separately.
3. **The bottleneck moved again: the DuckDB transaction now takes 94–98% of the time.**
   Per message that is about 4.7 ms at batch 500 (1 / 211 msg/s × 98%), against 11.5 ms one
   at a time. Batching removed the fixed cost of each commit; what is left is the work per
   row: one lookup and one upsert per change, each a separate call from Python.
4. Batches were smaller than the limit on average: 83 messages for a limit of 100 (345
   transactions), 329 for 500 (87). Why is not analysed yet; every message's `batch_size`
   is in the runs' `metrics.csv`.

Batching stays off by default (`BATCH_MAX_MESSAGES=1`) until the crash tests of v2.0.4 have
run against it.

