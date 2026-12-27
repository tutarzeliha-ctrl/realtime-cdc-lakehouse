"""Offline recovery tests (v2.0.4): the consumer dies at each of the four points of a batch,
restarts, and must end with every row once, a complete Parquet snapshot, the right Kafka
offset and no temporary files left behind.

The process death is simulated: os._exit raises instead of ending pytest, and the DuckDB
connection is closed without COMMIT, which rolls back an open transaction as a real crash
would. bench/run_crash.py does the same with real processes, Kafka and PostgreSQL.
"""

from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import pytest
from kafka.structs import TopicPartition

import lakehouse_consumer as consumer
from test_bench import _insert_message

TOPIC = "dbserver1.public.bench_orders"
TP = TopicPartition(TOPIC, 0)


class Died(BaseException):
    """BaseException, like a real os._exit: the export's `except Exception` cleanup must not run."""

    pass


@pytest.fixture(autouse=True)
def no_real_exit(monkeypatch):
    def fake_exit(code):
        raise Died(code)

    monkeypatch.setattr(consumer.os, "_exit", fake_exit)
    yield
    consumer.configure_crash(None)


def _batches():
    msgs = [consumer.BufferedMessage(i, _insert_message(9_000_000 + i)) for i in range(6)]
    return msgs[:3], msgs[3:]


def _parquet_rows(path: Path) -> int:
    # Own connection, closed at once: on Windows an open handle on the snapshot makes the
    # consumer's os.replace fail with "access denied" (duckdb.sql keeps a shared one).
    conn = duckdb.connect()
    try:
        return conn.execute(f"SELECT COUNT(*) FROM read_parquet('{path.as_posix()}')").fetchone()[0]
    finally:
        conn.close()


def _temp_files(folder: Path) -> list:
    return sorted(p.name for p in folder.glob(".*.parquet.tmp"))


def _start(db: Path, parquet: Path):
    """What run_consumer_loop does before its first poll."""
    conn = duckdb.connect(str(db))
    consumer.init_duckdb(conn)
    consumer.cleanup_stale_temp_files(str(parquet))
    consumer.export_parquet_atomic(conn, str(parquet))
    return conn


def _committed(kafka):
    return [c.args[0][TP].offset for c in kafka.commit.call_args_list]


# After a crash in batch 2 (offsets 3-5), with batch 1 (offsets 0-2) fully done:
# rows in DuckDB, rows in the Parquet file, and whether a temporary file is left.
EXPECTED_AT_CRASH = {
    "in_transaction": (3, 3, False),  # batch 2 never committed
    "after_db_commit": (6, 3, False),  # DuckDB ahead of the snapshot
    "during_export": (6, 3, True),  # half-written temp file, old snapshot intact
    "after_export": (6, 6, False),  # only the Kafka offset is behind
}


@pytest.mark.parametrize("point", consumer.CRASH_POINTS)
def test_crash_and_restart(point, tmp_path):
    db, parquet = tmp_path / "bench.duckdb", tmp_path / "bench_snapshot.parquet"
    first, second = _batches()

    conn = _start(db, parquet)
    kafka = MagicMock()
    consumer.configure_crash(point, batch=2)
    consumer.process_batch(conn, kafka, TOPIC, 0, first, parquet_path=str(parquet))
    with pytest.raises(Died):
        consumer.process_batch(conn, kafka, TOPIC, 0, second, parquet_path=str(parquet))
    conn.close()  # the process is gone
    assert _committed(kafka) == [3]  # Kafka never saw batch 2 committed

    rows, snapshot_rows, temp_left = EXPECTED_AT_CRASH[point]
    check = duckdb.connect(str(db))
    assert check.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == rows
    check.close()
    assert _parquet_rows(parquet) == snapshot_rows
    assert bool(_temp_files(tmp_path)) is temp_left

    # Restart without the crash: Kafka redelivers from its committed offset, 3.
    consumer.configure_crash(None)
    conn = _start(db, parquet)
    kafka = MagicMock()
    consumer.process_batch(conn, kafka, TOPIC, 0, second, parquet_path=str(parquet))

    ids = [r[0] for r in conn.execute("SELECT order_id FROM orders ORDER BY order_id").fetchall()]
    assert ids == [9_000_000 + i for i in range(6)]  # every row, once
    assert consumer.get_last_applied_offset(conn, TOPIC, 0) == 5
    conn.close()
    assert _parquet_rows(parquet) == 6
    assert _committed(kafka) == [6]
    assert _temp_files(tmp_path) == []


def test_cleanup_removes_only_this_consumers_temp_files(tmp_path):
    parquet = tmp_path / "orders_snapshot.parquet"
    stale = [
        tmp_path / ".orders_snapshot_ab12.parquet.tmp",
        tmp_path / ".dead_letters_cd34.parquet.tmp",
    ]
    kept = [
        tmp_path / "orders_snapshot.parquet",
        tmp_path / "notes.tmp",
        tmp_path / ".other_x.parquet.tmp",
    ]
    for f in stale + kept:
        f.write_bytes(b"x")
    assert consumer.cleanup_stale_temp_files(str(parquet)) == 2
    assert all(not f.exists() for f in stale)
    assert all(f.exists() for f in kept)


def test_unknown_crash_point_is_rejected():
    with pytest.raises(ValueError):
        consumer.configure_crash("somewhere_else")


def test_crash_injection_is_off_unless_configured(tmp_path):
    consumer.configure_crash(None)
    conn = _start(tmp_path / "b.duckdb", tmp_path / "s.parquet")
    first, second = _batches()
    for batch in (first, second):
        consumer.process_batch(
            conn, MagicMock(), TOPIC, 0, batch, parquet_path=str(tmp_path / "s.parquet")
        )
    assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 6
    conn.close()


# --- the live tests' checks (bench/recovery.py) ---------------------------------------

from bench.recovery import duckdb_state, expected_at_crash, temp_files  # noqa: E402


def _state(last, committed, duck_rows, parquet_rows, temps=()):
    return {
        "duckdb_last_applied_offset": last,
        "kafka_committed_offset": committed,
        "duckdb_rows": duck_rows,
        "parquet_rows": parquet_rows,
        "temp_files": list(temps),
    }


@pytest.mark.parametrize(
    "point, s",
    [
        ("in_transaction", _state(199, 200, 200, 200)),
        ("after_db_commit", _state(299, 200, 300, 200)),
        ("during_export", _state(299, 200, 300, 200, [".bench_snapshot_x.parquet.tmp"])),
        ("after_export", _state(299, 200, 300, 300)),
    ],
)
def test_each_crash_point_has_its_own_expected_state(point, s):
    assert expected_at_crash(point, s)["as_expected"] is True


def test_a_state_from_the_wrong_point_is_flagged():
    after_commit = _state(299, 200, 300, 200)
    assert expected_at_crash("in_transaction", after_commit)["as_expected"] is False
    assert expected_at_crash("after_export", after_commit)["as_expected"] is False


def test_live_checks_read_the_run_folder(tmp_path):
    conn = _start(tmp_path / "bench.duckdb", tmp_path / "bench_snapshot.parquet")
    first, _ = _batches()
    consumer.process_batch(
        conn, MagicMock(), TOPIC, 0, first, parquet_path=str(tmp_path / "bench_snapshot.parquet")
    )
    conn.close()
    (tmp_path / ".bench_snapshot_ab.parquet.tmp").write_bytes(b"x")
    assert duckdb_state(tmp_path) == {"rows": 3, "last_applied_offset": 2}
    assert temp_files(tmp_path) == [".bench_snapshot_ab.parquet.tmp"]
