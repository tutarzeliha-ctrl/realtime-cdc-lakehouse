"""Steady-rate test (latency): the consumer is running and caught up, rows arrive at a
fixed rate, and each message's end-to-end latency is measured: PostgreSQL commit
(Debezium source.ts_ms) to the moment the consumer committed the Kafka offset.

    python -m bench.run_rate --rows 600 --per-second 20

The consumer starts with a new group at the END of the bench topic (latest), so older
bench messages are not replayed. Warm-up rows are inserted until the consumer has
processed one, which shows it has joined the group; they are not measured.
"""

from __future__ import annotations

import argparse
import json
import platform
import time

from bench.common import count_metric_rows, new_run_dir, start_consumer, stop, topic_end_offset
from bench.load_generator import insert_at_rate, insert_burst
from bench.stats import read_metrics, summarize_latency


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--per-second", type=float, required=True)
    parser.add_argument("--timeout-s", type=float, default=1800)
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1,
        help="messages per DuckDB transaction; 1 = one at a time (baseline)",
    )
    parser.add_argument(
        "--batch-wait-ms",
        type=int,
        default=1000,
        help="a batch also closes when its oldest message has waited this long",
    )
    args = parser.parse_args()

    suffix = "" if args.batch_size == 1 else f"_b{args.batch_size}"
    run_dir = new_run_dir(f"rate{args.per_second:g}{suffix}")
    proc = start_consumer(
        run_dir,
        auto_offset_reset="latest",
        batch_max_messages=args.batch_size,
        batch_max_wait_ms=args.batch_wait_ms,
    )
    try:
        warmups = 0
        while count_metric_rows(run_dir) == 0:
            if proc.poll() is not None:
                raise SystemExit(f"The consumer stopped; see {run_dir / 'consumer.log'}")
            insert_burst(1)
            warmups += 1
            time.sleep(5)
        # Warm-up rows sent before the consumer joined are skipped (it starts at the end),
        # so wait a few seconds for any still in flight instead of counting them.
        time.sleep(3)

        from_offset = topic_end_offset()
        already = count_metric_rows(run_dir)
        print(
            f"Consumer ready after {warmups} warm-up row(s). Sending {args.rows} rows at {args.per_second}/s"
        )
        first, last, achieved = insert_at_rate(args.rows, args.per_second)

        started = time.time()
        while count_metric_rows(run_dir) < already + args.rows:
            if proc.poll() is not None:
                raise SystemExit(f"The consumer stopped; see {run_dir / 'consumer.log'}")
            if time.time() - started > args.timeout_s:
                raise SystemExit("Timed out waiting for the consumer to finish")
            time.sleep(1)
    finally:
        stop(proc)

    summary = {
        "kind": "rate",
        "run": run_dir.name,
        "target_rows_per_s": args.per_second,
        "batch_size": args.batch_size,
        "batch_wait_ms": args.batch_wait_ms,
        "achieved_rows_per_s": round(achieved, 2),
        "order_ids": [first, last],
        "from_offset": from_offset,
        "machine": {
            "system": platform.platform(),
            "python": platform.python_version(),
            "processor": platform.processor(),
        },
        **summarize_latency(read_metrics(run_dir / "metrics.csv"), from_offset=from_offset),
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
