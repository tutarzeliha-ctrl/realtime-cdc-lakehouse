# ClickHouse as the analytics store (v2.1, in progress)

ClickHouse runs next to the existing pipeline in Docker Compose (`clickhouse/clickhouse-server:25.8`, service `clickhouse`). Since step 3 it reads the CDC topic itself, and since step 4 older orders are backfilled from the Parquet snapshot; this page records each step and what it showed.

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

## Step 3: the CDC stream into ClickHouse (31 Dec 2026)

ClickHouse reads the topic itself; the Python consumer and DuckDB are not changed. `clickhouse/orders_cdc.sql` creates:

| Object | Role |
|---|---|
| `orders_kafka` | Kafka engine table on `dbserver1.public.orders`, consumer group `clickhouse-orders-v1`, its own offsets |
| `orders_cdc_mv` | materialized view that unpacks each Debezium message: `after` for c/r/u, `before` for d, the precise decimal `amount` decoded from base64 |
| `orders_cdc` | `ReplacingMergeTree(kafka_offset, is_deleted)`, every change kept, version = Kafka offset |
| `orders_current` | view with `FINAL`: one live row per order, deletes excluded |

Choice: ClickHouse's own Kafka engine instead of adding a second write to the Python consumer. DuckDB and ClickHouse cannot share one transaction, so a crash between two writes in one program would leave them out of step; with separate consumer groups each store tracks its own offsets. The Kafka engine delivers at least once, so a message can arrive twice; a repeated message has the same offset, so `FINAL` still returns one row (checked offline with chdb: offset 12 sent twice, one row returned).

Live test, 31 Dec 2026: order 901 inserted (150.250, CREATED), updated to PAID, updated to 210.750 SHIPPED, then deleted; order 902 inserted (99.900, CREATED).

| Query | Result |
|---|---|
| `orders_cdc` for 901 and 902 | 901: one row, `op = d`, offset 14, `is_deleted = 1`, amount 210.75. 902: one row, `op = c`, offset 15 |
| `orders_current` for 901 and 902 | 902 only, CREATED, 99.9 |

Different from what was expected: 901 kept one row, not four. The four changes reached ClickHouse close together, and `optimize_on_insert` is on (`system.settings` shows 1), which applies the ReplacingMergeTree rule to rows in the same insert block before they are written. That is consistent with one row, but the block boundaries were not inspected, so it is the likely cause, not a proven one. It does not change the result: the newest version wins either way, and the earlier steps showed that versions arriving in separate inserts are kept until a merge.

## Step 4: backfill from the Parquet snapshot (31 Dec 2026)

The topic only holds what Kafka still retains, so orders whose messages have expired never reached ClickHouse. `clickhouse/backfill_from_snapshot.sql` loads them from `orders_snapshot.parquet`, the snapshot the DuckDB consumer writes (7 rows; columns `order_id`, `customer_name`, `amount`, `status`, `created_at`, `updated_at`, `is_deleted`). Two rules keep Kafka the source of truth:

1. Snapshot rows get version `kafka_offset = 0`, so any version that came from Kafka is newer. A larger version (a big constant, or the snapshot time in milliseconds) would make an old snapshot row beat a delete row from Kafka and bring a deleted order back.
2. Only orders that ClickHouse has never seen are loaded. Offsets start at 0, so without this rule a snapshot row could tie with the first Kafka message of an order. The same rule makes the backfill safe to run twice.

Deleted orders in the snapshot are loaded as delete rows (`is_deleted = 1`). ClickHouse reads the file from its `user_files` folder:

```powershell
docker compose cp orders_snapshot.parquet clickhouse:/var/lib/clickhouse/user_files/orders_snapshot.parquet
Get-Content .\clickhouse\backfill_from_snapshot.sql -Raw | docker compose exec -T clickhouse clickhouse-client --user lakehouse_user --password change_me_local_password --multiquery
```

Run on 31 Dec 2026:

| Check | Result |
|---|---|
| live orders (`orders_current`) before | 1 (order 902, from Kafka) |
| rows added by the backfill | 7: 6 live, 1 deleted |
| live orders after | 7: orders 1, 301, 302, 501, 502, 503, 902 |
| live orders after running the backfill a second time | 7, nothing added |
| order 901 (deleted through Kafka) | still hidden |

What this run did not test: none of the 7 snapshot orders was already in ClickHouse, so rule 2 skipped nothing live. The case where the snapshot holds an older version of an order that Kafka has since changed or deleted was checked offline with chdb (an order deleted at offset 13 stayed deleted, its snapshot row was not loaded).

## Step 5: reconciliation against PostgreSQL (31 Dec 2026)

`clickhouse/reconcile.sql` compares ClickHouse with the source of truth, PostgreSQL `public.orders`. ClickHouse reads PostgreSQL directly with the `postgresql()` table function over the Compose network, so both sides are read at the same moment and nothing is exported. It joins the two sides on `order_id` (full outer join) and reports every order that is only on one side or has a different `status`, `amount` or `customer_name`.

```powershell
Get-Content .\clickhouse\reconcile.sql -Raw | docker compose exec -T clickhouse clickhouse-client --user lakehouse_user --password change_me_local_password --multiquery --format PrettyCompact
```

The script was first run offline (chdb) on data with three planted errors (a different status, an order only in PostgreSQL, an order only in ClickHouse); it found all three and returned `FAIL`.

Run on 31 Dec 2026, with the CDC stream quiet:

| Check | Result |
|---|---|
| orders in PostgreSQL | 7 |
| live orders in ClickHouse | 7 |
| only in PostgreSQL / only in ClickHouse | 0 / 0 |
| value differences | 0 |
| differences listed (check 2) | none (empty result) |
| verdict | PASS |

Limits of this check: 7 orders is a small sample; `created_at` is not compared; a change still on its way through Kafka would show up as a difference, so the check is only meaningful when the stream is quiet.

## Not done yet

- Cutover: nothing reads from ClickHouse yet; dbt and Airflow still use DuckDB.
- `orders_cdc.sql`, the backfill and the reconciliation are run by hand; they are not part of CI, the Compose start-up or an Airflow schedule.
- `FINAL` and `argMax` were checked for correctness on two orders, not for speed.
- Delete rows are never cleaned up here; removing them for good (`OPTIMIZE ... FINAL CLEANUP`) is not tested and would bring back the problem above.
