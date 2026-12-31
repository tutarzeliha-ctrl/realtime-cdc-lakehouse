-- v2.1 step 3: ClickHouse reads the CDC topic itself and keeps the latest version of each order.
--
--   Kafka topic dbserver1.public.orders
--     -> lakehouse.orders_kafka      (Kafka engine: a queue, holds no data)
--     -> lakehouse.orders_cdc_mv     (materialized view: unpacks each Debezium message)
--     -> lakehouse.orders_cdc        (ReplacingMergeTree(kafka_offset, is_deleted): every change kept)
--     -> lakehouse.orders_current    (view: FINAL, one live row per order)
--
-- The Kafka engine delivers at least once: after a restart, a message can be written twice.
-- That is harmless here: a repeated message has the same kafka_offset, so FINAL keeps one row.
-- All messages of one order share a key, so they sit in one partition and their offsets
-- are in order, the offset is therefore a valid version per order.
-- It uses its own consumer group, so the DuckDB consumer's offsets are not touched.

CREATE TABLE IF NOT EXISTS lakehouse.orders_cdc
(
    order_id        Int64,
    customer_name   String,
    amount          Decimal(18, 3),
    status          LowCardinality(String),
    created_at      DateTime64(6, 'UTC'),
    op              LowCardinality(String),
    source_ts_ms    Int64,
    kafka_partition UInt32,
    kafka_offset    UInt64,
    is_deleted      UInt8,
    ingested_at     DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(kafka_offset, is_deleted)
ORDER BY order_id;

CREATE TABLE IF NOT EXISTS lakehouse.orders_kafka
(
    raw String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list  = 'dbserver1.public.orders',
    kafka_group_name  = 'clickhouse-orders-v1',
    kafka_format      = 'JSONAsString',
    kafka_num_consumers = 1;

-- Debezium JSON: {"schema": ..., "payload": {op, before, after, source}} or the bare envelope.
-- Inserts, snapshot reads and updates use "after", a delete (op = 'd') uses "before"
-- (the table has REPLICA IDENTITY FULL) and is stored as the newest version with is_deleted = 1.
-- amount: decimal.handling.mode = precise sends the unscaled value as base64 big-endian bytes,
-- scale 3, so 25.500 arrives as 25500 encoded, the expression below decodes it.
CREATE MATERIALIZED VIEW IF NOT EXISTS lakehouse.orders_cdc_mv TO lakehouse.orders_cdc AS
WITH
    if(JSONHas(raw, 'payload'), JSONExtractRaw(raw, 'payload'), raw) AS env,
    JSONExtractString(env, 'op') AS op_code,
    if(op_code = 'd', JSONExtractRaw(env, 'before'), JSONExtractRaw(env, 'after')) AS r
SELECT
    JSONExtractInt(r, 'order_id')                                     AS order_id,
    JSONExtractString(r, 'customer_name')                             AS customer_name,
    toDecimal64(reinterpretAsUInt64(reverse(unhex(leftPad(
        hex(tryBase64Decode(JSONExtractString(r, 'amount'))), 16, '0')))), 3) / 1000 AS amount,
    JSONExtractString(r, 'status')                                    AS status,
    parseDateTime64BestEffortOrZero(JSONExtractString(r, 'created_at'), 6, 'UTC') AS created_at,
    op_code                                                           AS op,
    JSONExtract(env, 'source', 'ts_ms', 'Int64')                      AS source_ts_ms,
    toUInt32(_partition)                                              AS kafka_partition,
    _offset                                                           AS kafka_offset,
    toUInt8(op_code = 'd')                                            AS is_deleted
FROM lakehouse.orders_kafka
WHERE op_code IN ('c', 'r', 'u', 'd') AND JSONExtractInt(r, 'order_id') > 0;

-- What dashboards read: one live row per order, deletes excluded.
CREATE VIEW IF NOT EXISTS lakehouse.orders_current AS
SELECT order_id, customer_name, amount, status, created_at, kafka_offset
FROM lakehouse.orders_cdc FINAL;
