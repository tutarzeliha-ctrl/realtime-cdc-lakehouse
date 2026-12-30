-- v2.1 step 2a: how ReplacingMergeTree keeps the latest row per key.
-- Order 42 changes three times; each change is a separate INSERT,
-- so ClickHouse stores it in a separate part and has not merged them yet.
-- The version column is the Kafka offset: a later message always has a larger offset.

DROP TABLE IF EXISTS lakehouse.orders_demo;

CREATE TABLE lakehouse.orders_demo
(
    order_id     UInt32,
    status       String,
    kafka_offset UInt64
)
ENGINE = ReplacingMergeTree(kafka_offset)
ORDER BY order_id;

INSERT INTO lakehouse.orders_demo VALUES (42, 'created', 10);
INSERT INTO lakehouse.orders_demo VALUES (42, 'paid',    11);
INSERT INTO lakehouse.orders_demo VALUES (42, 'shipped', 12);

-- 1. Before any merge: plain SELECT
SELECT '1 plain SELECT' AS step, order_id, status, kafka_offset
FROM lakehouse.orders_demo
ORDER BY kafka_offset;

-- 2. Before any merge: SELECT ... FINAL
SELECT '2 FINAL' AS step, order_id, status, kafka_offset
FROM lakehouse.orders_demo FINAL;

-- 3. Before any merge: latest row chosen by the query itself
-- (aliases differ from the column names: in ClickHouse an alias named kafka_offset
-- would replace the column inside argMax and fail with ILLEGAL_AGGREGATION)
SELECT '3 argMax' AS step, order_id,
       argMax(status, kafka_offset) AS latest_status,
       max(kafka_offset)            AS latest_offset
FROM lakehouse.orders_demo
GROUP BY order_id;

-- 4. How many parts hold the data right now
SELECT '4 active parts' AS step, count() AS parts
FROM system.parts
WHERE database = 'lakehouse' AND table = 'orders_demo' AND active;

-- 5. Force the merge that ClickHouse would otherwise run in its own time
OPTIMIZE TABLE lakehouse.orders_demo FINAL;

SELECT '5 plain SELECT after merge' AS step, order_id, status, kafka_offset
FROM lakehouse.orders_demo;

SELECT '6 active parts after merge' AS step, count() AS parts
FROM system.parts
WHERE database = 'lakehouse' AND table = 'orders_demo' AND active;
