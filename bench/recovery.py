"""What a crashed or restarted bench consumer left on disk, and the checks the recovery
tests (v2.0.4) make against it. Used by run_crash.py and run_kill.py."""

from __future__ import annotations

import time
from pathlib import Path

from bench.common import BENCH_TOPIC, committed_offset

SNAPSHOT = "bench_snapshot.parquet"


def temp_files(run_dir: Path) -> list[str]:
    """Temporary export files: a uniquely named .<name>_<random>.parquet.tmp is written
    before each rename, so one is left behind only if the process died in between."""
    return sorted(p.name for p in Path(run_dir).glob(".*.parquet.tmp"))


def parquet_rows(run_dir: Path) -> int | None:
    import duckdb

    path = Path(run_dir) / SNAPSHOT
    if not path.exists():
        return None
    # Own connection, closed at once: on Windows an open handle on the snapshot makes the
    # restarted consumer's os.replace fail with "access denied".
    conn = duckdb.connect()
    try:
        return conn.execute(f"SELECT COUNT(*) FROM read_parquet('{path.as_posix()}')").fetchone()[0]
    finally:
        conn.close()


def duckdb_state(run_dir: Path) -> dict:
    """Rows and the last applied offset in the run's DuckDB file. Opened read-write, so
    committed changes still in the write-ahead log are applied, as on a restart."""
    conn = _connect_when_free(Path(run_dir) / "bench.duckdb")
    try:
        rows = conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]
        last = conn.execute(
            "SELECT last_applied_offset FROM cdc_offsets WHERE topic = ? AND partition_id = 0",
            [BENCH_TOPIC],
        ).fetchone()
    finally:
        conn.close()
    return {"rows": rows, "last_applied_offset": None if last is None else int(last[0])}


def _connect_when_free(path: Path, attempts: int = 20):
    """Open a DuckDB file that a just-stopped consumer may still hold for a moment.
    On a non-English Windows, DuckDB's "file is in use" message arrives in the local code
    page and surfaces as a UnicodeDecodeError instead of an IOException; both mean wait."""
    import duckdb

    for attempt in range(attempts):
        try:
            return duckdb.connect(str(path))
        except (duckdb.IOException, UnicodeDecodeError):
            if attempt == attempts - 1:
                raise
            time.sleep(0.5)


def state(run_dir: Path, group_id: str) -> dict:
    db = duckdb_state(run_dir)
    return {
        "duckdb_rows": db["rows"],
        "duckdb_last_applied_offset": db["last_applied_offset"],
        "kafka_committed_offset": committed_offset(group_id),
        "parquet_rows": parquet_rows(run_dir),
        "temp_files": temp_files(run_dir),
    }


def expected_at_crash(point: str, s: dict) -> dict:
    """The state each crash point should leave, written down before the run (v2.0.4
    design). `ahead` = DuckDB has applied offsets that Kafka has not been told about."""
    next_in_duckdb = (s["duckdb_last_applied_offset"] or -1) + 1
    ahead = next_in_duckdb > (s["kafka_committed_offset"] or 0)
    snapshot_current = s["parquet_rows"] == s["duckdb_rows"]
    temp_left = bool(s["temp_files"])
    expected = {
        "in_transaction": (False, True, False),  # batch rolled back, nothing ahead
        "after_db_commit": (True, False, False),  # DuckDB ahead of snapshot and Kafka
        "during_export": (True, False, True),  # half-written temp file left
        "after_export": (True, True, False),  # only Kafka behind
    }[point]
    observed = (ahead, snapshot_current, temp_left)
    names = ("duckdb_ahead_of_kafka", "snapshot_matches_duckdb", "temp_file_left")
    return {
        "expected": dict(zip(names, expected, strict=True)),
        "observed": dict(zip(names, observed, strict=True)),
        "as_expected": observed == expected,
    }


def wait_until_committed(group_id: str, target: int, proc, timeout_s: float = 600) -> float:
    """Wait for the group's committed offset to reach `target`; returns the seconds taken."""
    started = time.monotonic()
    while True:
        committed = committed_offset(group_id)
        if committed is not None and committed >= target:
            return time.monotonic() - started
        if proc.poll() is not None:
            raise SystemExit(
                f"The consumer stopped (exit code {proc.returncode}) before catching up"
            )
        if time.monotonic() - started > timeout_s:
            raise SystemExit(f"Timed out at committed offset {committed}, expected {target}")
        time.sleep(1)
