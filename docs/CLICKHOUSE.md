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

## Step 2b: how deletes are kept (31 Dec 2026)

A delete is not removed in place either. A Debezium delete (`op = 'd'`) becomes the newest version of the row with `is_deleted = 1`, in a `ReplacingMergeTree(kafka_offset, is_deleted)` table. `clickhouse/delete_demo.sql` changes order 42 three times and deletes it at offset 13; order 43 is created at offset 14 and never deleted, as a control. Run on 31 Dec 2026:

| Step | Result |
|---|---|
| 1. plain `SELECT` before any merge | 5 rows, the delete included |
| 2. `SELECT ... FINAL` | order 43 only |
| 3. `argMax(..., kafka_offset) ... HAVING latest_deleted = 0` | order 43 only |
| 4. plain `SELECT` after `OPTIMIZE TABLE ... FINAL` | order 42 with `is_deleted = 1`, and order 43 |
| 5. `count()` with `FINAL` | 1 |

Step 4 is the one to remember: after the merge the delete row is still there. It works as a tombstone: if an older message for order 42 arrives later (offset 12, for example during a backfill), the delete at offset 13 still has the larger offset, so the order stays deleted. Without it, the old row would be the latest one and the deleted order would come back. So the delete rows are kept, and every query on this table filters them: plain `SELECT` would count order 42 as live.

## Not done yet

- Writing the CDC stream into ClickHouse, backfill from the Parquet snapshot, and a reconciliation against DuckDB before any cutover.
- `FINAL` and `argMax` were checked for correctness on two orders, not for speed.
- Delete rows are never cleaned up here; removing them for good (`OPTIMIZE ... FINAL CLEANUP`) is not tested and would bring back the problem above.
