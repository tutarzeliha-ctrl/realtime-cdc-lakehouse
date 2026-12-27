"""Synthetic load: INSERTs into public.bench_orders, which Debezium captures to its own
topic (dbserver1.public.bench_orders). The real orders table and topic are not touched.

Rows go through PostgreSQL, not straight into Kafka, so the consumer reads real Debezium
messages (same envelope, same precise decimals) instead of a hand-made copy of them.

    python -m bench.load_generator burst --rows 1000            # one backlog, in batches
    python -m bench.load_generator rate --rows 600 --per-second 20

order_id starts at 9,000,000 and continues after the highest bench id already there.
"""

from __future__ import annotations

import argparse
import subprocess
import time

from bench.common import BENCH_TABLE, PSQL, ROOT, next_bench_id, psql


def insert_burst(rows: int, batch: int = 500) -> tuple[int, int]:
    """Insert `rows` rows in transactions of `batch` rows. Returns (first_id, last_id)."""
    first = next_bench_id()
    statements = []
    for start in range(first, first + rows, batch):
        end = min(start + batch - 1, first + rows - 1)
        statements.append(
            f"INSERT INTO {BENCH_TABLE} (order_id, customer_name, amount, status) "
            f"SELECT g, 'Bench ' || g, round((1 + random() * 499)::numeric, 3), 'CREATED' "
            f"FROM generate_series({start}, {end}) AS g;"
        )
    psql("\n".join(statements))
    return first, first + rows - 1


def insert_at_rate(rows: int, per_second: float) -> tuple[int, int, float]:
    """One INSERT (its own transaction) every 1/per_second seconds through one psql
    session. Returns (first_id, last_id, achieved rows per second)."""
    first = next_bench_id()
    proc = subprocess.Popen(PSQL, cwd=ROOT, stdin=subprocess.PIPE, text=True)
    interval = 1.0 / per_second
    started = time.perf_counter()
    try:
        for i in range(rows):
            # Scheduled against the start, so a slow write does not shift every later one.
            wait = started + i * interval - time.perf_counter()
            if wait > 0:
                time.sleep(wait)
            order_id = first + i
            proc.stdin.write(
                f"INSERT INTO {BENCH_TABLE} (order_id, customer_name, amount, status) "
                f"VALUES ({order_id}, 'Bench {order_id}', round((1 + random() * 499)::numeric, 3), 'CREATED');\n"
            )
            proc.stdin.flush()
    finally:
        proc.stdin.close()
        proc.wait()
    elapsed = time.perf_counter() - started
    achieved = (rows - 1) / elapsed if elapsed > 0 and rows > 1 else float(rows)
    if proc.returncode != 0:
        raise RuntimeError("psql exited with an error during the rate run")
    return first, first + rows - 1, achieved


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="mode", required=True)
    burst = sub.add_parser("burst", help="insert a backlog of rows")
    burst.add_argument("--rows", type=int, required=True)
    burst.add_argument("--batch", type=int, default=500)
    rate = sub.add_parser("rate", help="insert rows at a steady rate")
    rate.add_argument("--rows", type=int, required=True)
    rate.add_argument("--per-second", type=float, required=True)
    args = parser.parse_args()

    if args.mode == "burst":
        first, last = insert_burst(args.rows, args.batch)
        print(f"Inserted {args.rows} rows: order_id {first}..{last}")
    else:
        first, last, achieved = insert_at_rate(args.rows, args.per_second)
        print(
            f"Inserted {args.rows} rows: order_id {first}..{last}, {achieved:.1f} rows/s achieved"
        )


if __name__ == "__main__":
    main()
