"""Drain test (throughput): process every message in the bench topic from the start,
with a new consumer group and an empty DuckDB file, and measure how fast it goes.

    python -m bench.run_drain

Fill the topic first with `python -m bench.load_generator burst --rows N`. The run
writes bench/results/<time>_drain/ with metrics.csv (one row per message),
summary.json and consumer.log, and prints the summary.
"""

from __future__ import annotations

import argparse
import json
import platform
import time

from bench.common import count_metric_rows, new_run_dir, start_consumer, stop, topic_end_offset
from bench.stats import read_metrics, summarize_drain


def main() -> None:
    parser = argparse.ArgumentParser()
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

    expected = topic_end_offset()
    if expected == 0:
        raise SystemExit("The bench topic is empty. Run bench.load_generator burst first.")

    run_dir = new_run_dir("drain" if args.batch_size == 1 else f"drain_b{args.batch_size}")
    print(f"Draining {expected} messages into {run_dir}")
    started = time.time()
    proc = start_consumer(
        run_dir,
        auto_offset_reset="earliest",
        batch_max_messages=args.batch_size,
        batch_max_wait_ms=args.batch_wait_ms,
    )
    try:
        while count_metric_rows(run_dir) < expected:
            if proc.poll() is not None:
                raise SystemExit(f"The consumer stopped early; see {run_dir / 'consumer.log'}")
            if time.time() - started > args.timeout_s:
                raise SystemExit(
                    f"Timed out after {args.timeout_s} s at {count_metric_rows(run_dir)}/{expected}"
                )
            time.sleep(1)
    finally:
        stop(proc)

    summary = {
        "kind": "drain",
        "run": run_dir.name,
        "expected_messages": expected,
        "batch_size": args.batch_size,
        "batch_wait_ms": args.batch_wait_ms,
        "wall_clock_s_including_startup": round(time.time() - started, 1),
        "machine": {
            "system": platform.platform(),
            "python": platform.python_version(),
            "processor": platform.processor(),
        },
        **summarize_drain(read_metrics(run_dir / "metrics.csv")),
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
