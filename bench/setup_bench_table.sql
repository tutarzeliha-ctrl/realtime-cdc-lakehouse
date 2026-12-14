-- One-time setup on an existing installation (init.sql runs only on an empty volume).
-- Same statements as the bench part of init.sql.
CREATE TABLE IF NOT EXISTS public.bench_orders (
    order_id BIGINT PRIMARY KEY,
    customer_name VARCHAR(255) NOT NULL,
    amount NUMERIC(12, 3) NOT NULL,
    status VARCHAR(32) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE public.bench_orders REPLICA IDENTITY FULL;
