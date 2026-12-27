"""Random kill test (recovery): rows arrive at a steady rate while the consumer is killed
from outside at random moments and restarted, several times; at the end every row is
checked against PostgreSQL.

    python -m bench.run_kill --rows 3000 --per-second 100 --kills 5

run_crash.py tests the four points the design names; this tests the moments nobody
picked. The kill is a hard kill of the process and its children (TerminateProcess on
Windows, SIGKILL on Linux). The seed is printed and saved, so a failing run can be
repeated with --seed.

Writes bench/results/<time>_kill/ with summary.json and consumer.log.
"""

from __future__ import annotations

import argparse
import json
import platform
import random
import threading
import time

from bench.common import (
    count_metric_rows,
    kill_tree,
    new_run_dir,
    set_group_offset,
    start_consumer,
    stop,
    topic_end_offset,
)
from bench.load_generator import insert_at_rate
from bench.recovery import state, temp_files, wait_until_committed
from bench.verify import verify_run


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=3000)
    parser.add_argument("--per-second", type=float, default=100)
    parser.add_argument("--kills", type=int, default=5)
    parser.add_argument("--min-s", type=float, default=2.0, help="shortest life before a kill")
    parser.add_argument("--max-s", type=float, default=6.0, help="longest life before a kill")
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args()
    seed = args.seed if args.seed is not None else random.randrange(1_000_000)
    rng = random.Random(seed)

    run_dir = new_run_dir("kill")
    group = f"bench-{run_dir.name}"
    start = topic_end_offset()
    set_group_offset(group, start)
    print(f"Seed {seed}. Sending {args.rows} rows at {args.per_second}/s; {args.kills} kills")

    load: dict = {}

    def generate() -> None:
        try:
            load["first"], load["last"], load["achieved"] = insert_at_rate(
                args.rows, args.per_second
            )
        except Exception as exc:
            load["error"] = exc

    writer = threading.Thread(target=generate, daemon=True)
    writer.start()

    kills = []
    for i in range(args.kills):
        proc = start_consumer(run_dir, batch_max_messages=args.batch_size)
        life = rng.uniform(args.min_s, args.max_s)
        time.sleep(life)
        if proc.poll() is not None:
            raise SystemExit(
                f"The consumer stopped by itself (exit {proc.returncode}); see consumer.log"
            )
        kill_tree(proc)
        left = temp_files(run_dir)
        kills.append(
            {
                "kill": i + 1,
                "after_s": round(life, 2),
                "messages_applied_so_far": count_metric_rows(run_dir),
                "temp_files_left": left,
            }
        )
        print(
            f"  kill {i + 1}: after {life:.1f} s, {kills[-1]['messages_applied_so_far']} applied so far,"
            f" temp files left: {len(left)}"
        )
        time.sleep(1)

    writer.join()
    if "error" in load:
        raise SystemExit(f"The load generator failed: {load['error']}")
    temp_before_final_start = temp_files(run_dir)
    proc = start_consumer(run_dir, batch_max_messages=args.batch_size)
    try:
        caught_up_s = wait_until_committed(group, start + args.rows, proc)
    finally:
        stop(proc)

    final = state(run_dir, group)
    verify = verify_run(run_dir / "bench.duckdb", load["first"], load["last"])
    passed = (
        verify["ok"]
        and final["parquet_rows"] == final["duckdb_rows"] == args.rows
        and not final["temp_files"]
    )
    summary = {
        "kind": "kill",
        "run": run_dir.name,
        "seed": seed,
        "rows": args.rows,
        "target_rows_per_s": args.per_second,
        "achieved_rows_per_s": round(load["achieved"], 2),
        "order_ids": [load["first"], load["last"]],
        "batch_size": args.batch_size,
        "kills": kills,
        "temp_files_before_final_start": temp_before_final_start,
        "caught_up_after_last_restart_s": round(caught_up_s, 1),
        "after_restart": final,
        "verify": verify,
        "passed": passed,
        "machine": {"system": platform.platform(), "python": platform.python_version()},
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
