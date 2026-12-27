"""Overload test (backpressure): rows arrive faster than the consumer can apply them, and
once a second the run records the consumer group's lag in Kafka and the consumer's memory.

    python -m bench.run_overload --per-second 100 --seconds 60                  # one at a time
    python -m bench.run_overload --per-second 100 --seconds 60 --batch-size 100 # batched

What it shows: Kafka is pull-based, so a slow consumer leaves the backlog in Kafka as lag
instead of in its own memory. Lag should grow while the load is above capacity and fall to
0 after it; memory should stay flat. At the end every row is checked against PostgreSQL
(bench/verify.py): nothing missing, nothing extra, nothing changed.

Writes bench/results/<time>_overload.../ with samples.csv (one row per second),
metrics.csv, summary.json and consumer.log.
"""

from __future__ import annotations

import argparse
import csv
import json
import platform
import threading
import time

from bench.common import (
    BENCH_TOPIC,
    BOOTSTRAP,
    count_metric_rows,
    new_run_dir,
    start_consumer,
    stop,
    topic_end_offset,
)
from bench.load_generator import insert_at_rate, insert_burst
from bench.stats import max_batch_ms, read_metrics, summarize_overload
from bench.verify import verify_run


class LagProbe:
    """Reads the end of the topic and the group's committed offset without joining the
    group, so it does not trigger a rebalance."""

    def __init__(self, group_id: str):
        from kafka import KafkaConsumer
        from kafka.structs import TopicPartition

        self.tp = TopicPartition(BENCH_TOPIC, 0)
        self.client = KafkaConsumer(
            bootstrap_servers=BOOTSTRAP,
            group_id=group_id,
            enable_auto_commit=False,
            api_version=(2, 6, 0),
        )

    def read(self) -> tuple[int, int | None]:
        end = int(self.client.end_offsets([self.tp])[self.tp])
        committed = self.client.committed(self.tp)
        return end, committed

    def close(self) -> None:
        self.client.close()


def process_tree_rss_mb(pid: int) -> float | None:
    """Memory of the consumer and its children. On Windows a venv's python.exe starts the
    real interpreter as a child process, so the parent alone would look tiny."""
    import psutil

    try:
        proc = psutil.Process(pid)
        procs = [proc] + proc.children(recursive=True)
        return sum(p.memory_info().rss for p in procs) / (1024 * 1024)
    except psutil.NoSuchProcess:
        return None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--per-second", type=float, required=True)
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--batch-size", type=int, default=1)
    parser.add_argument("--batch-wait-ms", type=int, default=1000)
    parser.add_argument("--timeout-s", type=float, default=1800)
    args = parser.parse_args()
    rows = int(args.per_second * args.seconds)

    suffix = "" if args.batch_size == 1 else f"_b{args.batch_size}"
    run_dir = new_run_dir(f"overload{args.per_second:g}{suffix}")
    group_id = f"bench-{run_dir.name}"
    proc = start_consumer(
        run_dir,
        auto_offset_reset="latest",
        batch_max_messages=args.batch_size,
        batch_max_wait_ms=args.batch_wait_ms,
    )
    probe = LagProbe(group_id)
    samples: list[dict] = []
    load: dict = {}
    try:
        while count_metric_rows(run_dir) == 0:  # warm-up: the consumer has joined
            if proc.poll() is not None:
                raise SystemExit(f"The consumer stopped; see {run_dir / 'consumer.log'}")
            insert_burst(1)
            time.sleep(5)
        time.sleep(3)
        from_offset = topic_end_offset()
        print(f"Consumer ready. Sending {rows} rows at {args.per_second}/s for {args.seconds} s")

        def generate() -> None:
            try:
                load["first"], load["last"], load["achieved"] = insert_at_rate(
                    rows, args.per_second
                )
            except Exception as exc:  # reported by the main loop
                load["error"] = exc
            load["ended"] = time.monotonic()

        started = time.monotonic()
        writer = threading.Thread(target=generate, daemon=True)
        writer.start()
        while True:
            end, committed = probe.read()
            t = time.monotonic() - started
            lag = max(0, end - (committed if committed is not None else from_offset))
            samples.append(
                {
                    "t_s": round(t, 1),
                    "end_offset": end,
                    "committed": committed,
                    "lag": lag,
                    "rss_mb": process_tree_rss_mb(proc.pid),
                    "processed": count_metric_rows(run_dir),
                }
            )
            print(f"t={t:6.1f}s  lag={lag:6d}  rss={samples[-1]['rss_mb'] or 0:7.1f} MB")
            if proc.poll() is not None:
                raise SystemExit(f"The consumer stopped; see {run_dir / 'consumer.log'}")
            if "error" in load:
                raise SystemExit(f"The load generator failed: {load['error']}")
            if "ended" in load and committed is not None and committed >= from_offset + rows:
                break
            if t > args.timeout_s:
                raise SystemExit("Timed out waiting for the lag to reach 0")
            time.sleep(1)
        writer.join()
    finally:
        probe.close()
        stop(proc)

    with open(run_dir / "samples.csv", "w", newline="", encoding="utf-8") as fh:
        out = csv.DictWriter(fh, fieldnames=list(samples[0]))
        out.writeheader()
        out.writerows(samples)

    metrics = [r for r in read_metrics(run_dir / "metrics.csv") if r["offset"] >= from_offset]
    summary = {
        "kind": "overload",
        "run": run_dir.name,
        "target_rows_per_s": args.per_second,
        "achieved_rows_per_s": round(load["achieved"], 2),
        "rows": rows,
        "batch_size": args.batch_size,
        "batch_wait_ms": args.batch_wait_ms,
        "order_ids": [load["first"], load["last"]],
        "machine": {
            "system": platform.platform(),
            "python": platform.python_version(),
            "processor": platform.processor(),
        },
        **summarize_overload(samples, load["ended"] - started),
        "max_batch_ms": max_batch_ms(metrics),
        "max_poll_interval_ms": 300_000,
        "verify": verify_run(run_dir / "bench.duckdb", load["first"], load["last"]),
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
