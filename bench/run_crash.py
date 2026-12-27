"""Crash test (recovery): the consumer ends itself at a chosen point of a chosen batch,
with no cleanup, like a killed process; then it is restarted and must finish with every
row once, a complete Parquet snapshot and no temporary files left.

    python -m bench.run_crash --point after_db_commit
    python -m bench.run_crash --point all

Points (lakehouse_consumer.CRASH_POINTS): in_transaction, after_db_commit, during_export,
after_export. For each run the state at the crash is recorded and compared with what the
design says it should be (bench/recovery.py: expected_at_crash), before the restart.

Writes bench/results/<time>_crash_<point>/ with summary.json and consumer.log.
"""

from __future__ import annotations

import argparse
import json
import platform
import time

from bench.common import (
    kill_tree,
    new_run_dir,
    set_group_offset,
    start_consumer,
    stop,
    topic_end_offset,
    wait_for_end_offset,
)
from bench.load_generator import insert_burst
from bench.recovery import expected_at_crash, state, wait_until_committed
from bench.verify import verify_run

POINTS = ("in_transaction", "after_db_commit", "during_export", "after_export")
CRASH_EXIT_CODE = 86


def crash_one(point: str, rows: int, batch_size: int, crash_batch: int) -> dict:
    run_dir = new_run_dir(f"crash_{point}")
    group = f"bench-{run_dir.name}"
    start = topic_end_offset()
    set_group_offset(group, start)  # this run reads only its own rows
    first, last = insert_burst(rows)
    wait_for_end_offset(start + rows)
    print(f"\n[{point}] {rows} rows (order_id {first}..{last}); crash in batch {crash_batch}")

    proc = start_consumer(
        run_dir,
        batch_max_messages=batch_size,
        extra_env={"CRASH_AT": point, "CRASH_AT_BATCH": str(crash_batch)},
    )
    try:
        exit_code = proc.wait(timeout=300)
    finally:
        kill_tree(proc)  # any child left by the venv launcher
    at_crash = state(run_dir, group)
    check = expected_at_crash(point, at_crash)
    print(f"  exit code {exit_code}; at the crash: {json.dumps(at_crash)}")
    print(f"  as expected: {check['as_expected']}")

    restarted = time.monotonic()
    proc = start_consumer(run_dir, batch_max_messages=batch_size)
    try:
        caught_up_s = wait_until_committed(group, start + rows, proc)
    finally:
        stop(proc)
    final = state(run_dir, group)
    verify = verify_run(run_dir / "bench.duckdb", first, last)
    passed = (
        verify["ok"]
        and final["parquet_rows"] == final["duckdb_rows"] == rows
        and not final["temp_files"]
    )
    print(
        f"  after restart: {final['duckdb_rows']} rows, parquet {final['parquet_rows']}, "
        f"temp files {final['temp_files']}; verify ok={verify['ok']} -> {'PASS' if passed else 'FAIL'}"
    )

    summary = {
        "kind": "crash",
        "run": run_dir.name,
        "point": point,
        "rows": rows,
        "order_ids": [first, last],
        "batch_size": batch_size,
        "crash_batch": crash_batch,
        "exit_code": exit_code,
        "crash_exit_code_expected": CRASH_EXIT_CODE,
        "at_crash": at_crash,
        "check_at_crash": check,
        "caught_up_after_restart_s": round(caught_up_s, 1),
        "restart_total_s": round(time.monotonic() - restarted, 1),
        "after_restart": final,
        "verify": verify,
        "passed": passed,
        "machine": {"system": platform.platform(), "python": platform.python_version()},
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--point", required=True, choices=POINTS + ("all",))
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument(
        "--crash-batch",
        type=int,
        default=3,
        help="crash in this batch, so earlier batches are fully committed",
    )
    args = parser.parse_args()

    points = POINTS if args.point == "all" else (args.point,)
    results = [crash_one(p, args.rows, args.batch_size, args.crash_batch) for p in points]
    print("\nSummary")
    for r in results:
        print(
            f"  {r['point']:16s} exit={r['exit_code']}  as_expected_at_crash={r['check_at_crash']['as_expected']}"
            f"  verify={r['verify']['ok']}  {'PASS' if r['passed'] else 'FAIL'}"
        )


if __name__ == "__main__":
    main()
