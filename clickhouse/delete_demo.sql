-- v2.1 step 2b: how a delete is kept.
-- A delete is not removed in place: it is inserted as the newest version of the row,
-- marked is_deleted = 1. ReplacingMergeTree(kafka_offset, is_deleted) keeps the row with
-- the largest offset per order_id and treats it as deleted if that row says so.
-- Order 42: created (10), paid (11), shipped (12), deleted (13).
-- Order 43: created (14) and never deleted, as a control.

DROP TABLE IF EXISTS lakehouse.orders_delete_demo;

CREATE TABLE lakehouse.orders_delete_demo
(
    order_id     UInt32,
    status       String,
    kafka_offset UInt64,
    is_deleted   UInt8
)
ENGINE = ReplacingMergeTree(kafka_offset, is_deleted)
ORDER BY order_id;

INSERT INTO lakehouse.orders_delete_demo VALUES (42, 'created', 10, 0);
INSERT INTO lakehouse.orders_delete_demo VALUES (42, 'paid',    11, 0);
INSERT INTO lakehouse.orders_delete_demo VALUES (42, 'shipped', 12, 0);
-- Debezium sends op = 'd' with the row as it was before the delete; we keep that status.
INSERT INTO lakehouse.orders_delete_demo VALUES (42, 'shipped', 13, 1);
INSERT INTO lakehouse.orders_delete_demo VALUES (43, 'created', 14, 0);

-- 1. Before any merge: plain SELECT
SELECT '1 plain SELECT' AS step, order_id, status, kafka_offset, is_deleted
FROM lakehouse.orders_delete_demo
ORDER BY kafka_offset;

-- 2. Before any merge: SELECT ... FINAL
SELECT '2 FINAL' AS step, order_id, status, kafka_offset, is_deleted
FROM lakehouse.orders_delete_demo FINAL
ORDER BY order_id;

-- 3. Before any merge: latest row chosen by the query, deleted orders filtered out
SELECT '3 argMax' AS step, order_id,
       argMax(status, kafka_offset)     AS latest_status,
       max(kafka_offset)                AS latest_offset,
       argMax(is_deleted, kafka_offset) AS latest_deleted
FROM lakehouse.orders_delete_demo
GROUP BY order_id
HAVING latest_deleted = 0
ORDER BY order_id;

-- 4. Force the background merge, then read without FINAL
OPTIMIZE TABLE lakehouse.orders_delete_demo FINAL;

SELECT '4 plain SELECT after merge' AS step, order_id, status, kafka_offset, is_deleted
FROM lakehouse.orders_delete_demo
ORDER BY order_id;

-- 5. Count of orders that are not deleted, the way a dashboard would ask
SELECT '5 live orders, FINAL' AS step, count() AS orders
FROM lakehouse.orders_delete_demo FINAL;
