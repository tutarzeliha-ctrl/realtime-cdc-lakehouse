-- v2.1 step 5: reconcile ClickHouse with the source of truth, PostgreSQL public.orders.
-- ClickHouse reads PostgreSQL directly over the Compose network with the postgresql() table function,
-- so both sides are read at the same moment and nothing is exported to a file.
-- Pass condition: same live order count, no order on only one side, no value differences.
-- Run it with the CDC stream quiet: a change that is still on its way through Kafka shows up as a difference.

-- 1. Live order counts on both sides
SELECT
    '1 counts' AS check,
    (SELECT count() FROM postgresql('postgres:5432', 'app_db', 'orders', 'app_user', 'change_me_local_password', 'public')) AS postgres_orders,
    (SELECT count() FROM lakehouse.orders_current) AS clickhouse_orders;

-- 2. Every order that differs, with the reason
WITH
    pg AS (
        SELECT order_id, customer_name, toDecimal64(amount, 3) AS amount, status
        FROM postgresql('postgres:5432', 'app_db', 'orders', 'app_user', 'change_me_local_password', 'public')
    ),
    ch AS (
        SELECT order_id, customer_name, amount, toString(status) AS status
        FROM lakehouse.orders_current
    )
SELECT
    '2 differences' AS check,
    coalesce(pg.order_id, ch.order_id) AS order_id,
    multiIf(
        ch.order_id IS NULL, 'only in postgres',
        pg.order_id IS NULL, 'only in clickhouse',
        pg.status != ch.status, 'status differs',
        pg.amount != ch.amount, 'amount differs',
        pg.customer_name != ch.customer_name, 'customer_name differs',
        'same') AS result,
    pg.status AS pg_status, ch.status AS ch_status,
    pg.amount AS pg_amount, ch.amount AS ch_amount
FROM pg
FULL OUTER JOIN ch ON pg.order_id = ch.order_id
WHERE result != 'same'
ORDER BY order_id
SETTINGS join_use_nulls = 1;

-- 3. One line verdict
WITH
    pg AS (
        SELECT order_id, customer_name, toDecimal64(amount, 3) AS amount, status
        FROM postgresql('postgres:5432', 'app_db', 'orders', 'app_user', 'change_me_local_password', 'public')
    ),
    ch AS (
        SELECT order_id, customer_name, amount, toString(status) AS status
        FROM lakehouse.orders_current
    )
SELECT
    '3 verdict' AS check,
    countIf(ch.order_id IS NULL) AS only_in_postgres,
    countIf(pg.order_id IS NULL) AS only_in_clickhouse,
    countIf(pg.order_id IS NOT NULL AND ch.order_id IS NOT NULL
            AND (pg.status != ch.status OR pg.amount != ch.amount OR pg.customer_name != ch.customer_name)) AS value_differences,
    if(only_in_postgres + only_in_clickhouse + value_differences = 0, 'PASS', 'FAIL') AS result
FROM pg
FULL OUTER JOIN ch ON pg.order_id = ch.order_id
SETTINGS join_use_nulls = 1;
