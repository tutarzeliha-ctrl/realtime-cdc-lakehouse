# ClickHouse as the analytics store (v2.1, in progress)

ClickHouse runs next to the existing pipeline in Docker Compose (`clickhouse/clickhouse-server:25.8`, service `clickhouse`). Nothing in the CDC stream writes to it yet; this page records each step and what it showed.

## Step 1: service (30 Dec 2026)

`docker compose up -d clickhouse`; `docker compose ps` showed the service healthy, and `SELECT version()` returned `25.8.33.6`. The image is pinned for the same reason as the other services: the same code can behave differently on another version (DuckDB 0.10.0 failed a batch test that 2.0.1 passes).

## Step 2a: how updates are kept (30 Dec 2026)

ClickHouse does not update rows in place. A `ReplacingMergeTree(kafka_offset)` table ordered by `order_id` stores every change as a new row and, when it merges parts in the background, keeps only the row with the largest `kafka_offset` per `order_id`. The Kafka offset is the version because a later message always has a larger offset; the status text has no order.

`clickhouse/replacing_demo.sql` inserts order 42 three times (created at offset 10, paid at 11, shipped at 12), each in its own `INSERT`, so each change sits in its own part. Run on 30 Dec 2026:

| Step | Result |
|---|---|
| 1. plain `SELECT` before any merge | 3 rows: created, paid, shipped |
| 2. `SELECT ... FINAL` | 1 row: shipped, offset 12 |
| 3. `argMax(status, kafka_offset) ... GROUP BY order_id` | 1 row: shipped, offset 12 |
| 4. active parts | 3 |
| 5. plain `SELECT` after `OPTIMIZE TABLE ... FINAL` | 1 row: shipped, offset 12 |
| 6. active parts after the merge | 1 |

What this means for every query on this table: until ClickHouse has merged the parts, which happens in its own time, a plain `SELECT` returns old versions too. Queries must pick the latest row themselves, with `FINAL` or `argMax` / `row_number`. `OPTIMIZE ... FINAL` is used here only to show the merge; it is not a way to make plain `SELECT` correct in production.

Run it again:

```powershell
Get-Content .\clickhouse\replacing_demo.sql -Raw | docker compose exec -T clickhouse clickhouse-client --user lakehouse_user --password change_me_local_password --multiquery --format PrettyCompact
```

## Not done yet

- Deletes: a Debezium delete must also become the latest version, marked as deleted (an `is_deleted` column), or the old row stays visible.
- Writing the CDC stream into ClickHouse, backfill from the Parquet snapshot, and a reconciliation against DuckDB before any cutover.
- `FINAL` and `argMax` were checked for correctness on one order, not for speed.
