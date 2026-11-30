# Runbook

What to do when an Airflow task fails. Each failure message names the DAG, the task and the reason.

## `Stale data: N unprocessed message(s) … The consumer has probably stopped.`

From `cdc_freshness_check` or `daily_analytics.freshness_gate`.

1. Check whether the consumer process is running. If not, start it: `python .\lakehouse_consumer.py`.
2. If it is running, read its log:
   - `Consumer crashed, retrying in 3s: …` repeated → a system error (DuckDB file locked or out of space, Kafka unreachable). Message errors no longer stop the consumer; they are dead-lettered (see below). Fix the system cause; the consumer retries every 3 seconds and continues once the call succeeds (covered by unit tests; not tested live).
   - `Binder Error … not found` → the DuckDB file has an older schema. Follow "Rebuilding the local state" in the README.
3. Watch the lag go down: the next `cdc_freshness_check` run should succeed.
4. If `daily_analytics` was blocked, trigger it again in Airflow after the consumer has caught up.

## `Debezium is not capturing changes: …`

From `cdc_freshness_check.debezium_connector_is_running` or `daily_analytics.connector_gate`.

1. `Kafka Connect did not respond` → check `docker compose ps`. If `connect` is missing or exited, start it: `docker compose up -d connect`.
2. `Connector … is PAUSED / FAILED` or `Task 0 is FAILED: …` → read the first trace line in the message, then `curl.exe -s http://localhost:8083/connectors/orders-cdc-connector/status` for the full trace. After fixing the cause, restart the task: `curl.exe -s -X POST http://localhost:8083/connectors/orders-cdc-connector/tasks/0/restart`.
3. `NOT REGISTERED` → register the connector (README, "Setup").
4. Changes made while Debezium was down are kept by PostgreSQL in the replication slot, and Debezium reads them when it restarts (verified once: order 301, docs/VERIFICATION.md section 8). This holds only while the slot exists and PostgreSQL still has the WAL. Watch the consumer apply them, then check that the next `cdc_freshness_check` run passes.
5. While Debezium is down, the slot makes PostgreSQL keep WAL on disk. `replication_slot_wal_is_bounded` alerts when it passes the limit (see below).

## `Row count differs …` / `Total amount differs …`

From `daily_analytics.reconcile_source_with_snapshot`, after two retries.

1. Run `cdc_freshness_check`. If it fails, handle the stale data first.
2. If the consumer is up to date and the difference stays, compare the two sides by order:
   - PostgreSQL: `SELECT order_id, amount FROM public.orders ORDER BY order_id;`
   - Snapshot: `SELECT order_id, amount FROM read_parquet('orders_snapshot.parquet') WHERE NOT is_deleted ORDER BY order_id;`
3. A missing order points to a lost or skipped change; a different amount points to a decoding problem. Record what you find before rebuilding.

## `dbt_build` failed

Open the task log. A failing `accepted_values` test on `order_status` means the source sent a status that is not mapped yet (see docs/METRICS.md). Add the mapping and its definition before rerunning.

## `Topic 'dbserver1.public.orders' not found`

Debezium has not created the topic yet, or the connector is not registered. Check `curl.exe -s http://localhost:8083/connectors/orders-cdc-connector/status`.

## `N message(s) dead-lettered in the last 15 min …`

From `cdc_freshness_check.no_new_dead_letters`. The consumer skipped a message it could not apply and kept going. The check turns green again 15 minutes after the last dead letter; the rows stay in the table.

1. Stop the consumer for a moment (it holds the DuckDB lock) and look at the new rows:
   ```powershell
   @'
   import duckdb
   con = duckdb.connect("lakehouse.duckdb", read_only=True)
   for row in con.execute("SELECT kafka_offset, order_id, error_type, error_message, dead_lettered_at FROM cdc_dead_letters ORDER BY dead_lettered_at DESC LIMIT 10").fetchall():
       print(row)
   '@ | python -
   ```
   Or, without stopping the consumer, read `dead_letters.parquet` the same way with `read_parquet`.
2. Read `error_message` and `raw_value`: is the problem in the source data, in Debezium's configuration, or in the consumer's decoding?
3. Fix the cause. For the affected `order_id`, the state in `orders` is missing or out of date until the change is applied again (for example, by updating the order in PostgreSQL so Debezium sends a new event).
4. Record what happened. Do not delete the dead-letter row; it is the evidence.

Note on re-running the check: clearing a failed `no_new_dead_letters` task runs it again *now*. If the dead letter has left the 15-minute window, the new attempt is green and the run list shows the run as green. The red attempt and its log are still available under the task's tries. Look there before concluding that the check never fired.

## `Replication slot 'orders_cdc_slot' (…) retains N MB of WAL (limit M MB)`

From `cdc_freshness_check.replication_slot_wal_is_bounded`. PostgreSQL keeps all WAL that the slot still needs, so the source database's disk grows. The limit is `SLOT_WAL_ALERT_MB` (default 1024).

1. Read the state in the message:
   - `(inactive)` → Debezium is not connected. `debezium_connector_is_running` is usually red as well; follow "Debezium is not capturing changes" above. Starting Connect is not always enough (step 3).
   - `(active)` → Debezium is connected, but the WAL has not been released yet.
2. Compare what Debezium confirmed with what PostgreSQL keeps (read-only):
   ```powershell
   docker compose exec -T postgres psql -U app_user -d app_db -c "SELECT active, restart_lsn, confirmed_flush_lsn, pg_current_wal_lsn(), pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS not_confirmed_bytes FROM pg_replication_slots;"
   ```
   Use the raw byte columns: `pg_size_pretty` rounds, so a small move can look like no change.
3. If `not_confirmed_bytes` is small but `retained_bytes` stays high: Debezium has confirmed, and PostgreSQL moves `restart_lsn` only after a later confirmation. On a quiet `orders` table that confirmation does not come, because Debezium confirms only after changes to the tables it captures. Since v1.6 the heartbeat provides that change every 60 seconds: in the live test the WAL was released 4–6 minutes after Debezium reconnected, with no manual steps (docs/VERIFICATION.md, section 13). Wait at least two heartbeat cycles, then check `SELECT * FROM public.debezium_heartbeat;`: if `beat_at` is not moving, the heartbeat is not running (see below).
4. If `not_confirmed_bytes` is also high: Debezium is not reading. Check the connector status and the Connect log.
5. Heartbeat not moving: check that the table exists and that the connector runs the v1.6 configuration (`curl.exe -s http://localhost:8083/connectors/orders-cdc-connector/config` should list `heartbeat.interval.ms`); README, "Heartbeat", has the upgrade steps. Before v1.6, the WAL was released only by changes on `orders` (docs/VERIFICATION.md, section 12).
6. `does not exist` or `lost WAL` in the message: Debezium cannot resume from where it stopped. These two cases are covered by unit tests only and have not been tested live. Do not drop or recreate the slot without recording what happened first.
