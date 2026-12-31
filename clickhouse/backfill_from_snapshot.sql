-- v2.1 step 4: backfill orders that the Kafka topic no longer holds, from the DuckDB Parquet snapshot.
--
-- Two rules keep Kafka the source of truth:
--   1. Snapshot rows get version kafka_offset = 0, so any version that came from Kafka is newer.
--   2. Only orders that ClickHouse has never seen are loaded. Offsets start at 0, so without
--      this rule a snapshot row could tie with the first Kafka message of the same order.
-- Rule 2 also makes the backfill safe to run again: a second run finds nothing missing.
-- Deleted orders in the snapshot are loaded as delete rows (is_deleted = 1), so they stay hidden.
--
-- The snapshot must be inside the container first:
--   docker compose cp orders_snapshot.parquet clickhouse:/var/lib/clickhouse/user_files/orders_snapshot.parquet

INSERT INTO lakehouse.orders_cdc
    (order_id, customer_name, amount, status, created_at,
     op, source_ts_ms, kafka_partition, kafka_offset, is_deleted)
SELECT
    order_id,
    ifNull(customer_name, ''),
    ifNull(amount, toDecimal64(0, 3)),
    ifNull(status, ''),
    parseDateTime64BestEffortOrZero(ifNull(created_at, ''), 6, 'UTC'),
    'backfill',
    toInt64OrZero(ifNull(updated_at, '')),
    0,
    0,
    toUInt8(ifNull(is_deleted, false))
FROM file('orders_snapshot.parquet', 'Parquet')
WHERE order_id IS NOT NULL
  AND order_id NOT IN (SELECT order_id FROM lakehouse.orders_cdc);
