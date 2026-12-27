"""Offline tests for v2.0.3: the row-by-row check, the overload summary, the poll-interval
warning and the memory probe. No Kafka, PostgreSQL or Docker needed."""

import os
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import duckdb

import lakehouse_consumer as consumer
from bench.run_overload import process_tree_rss_mb
from bench.stats import max_batch_ms, summarize_overload
from bench.verify import compare, duckdb_rows, normalize
from test_bench import _insert_message

ROOT = Path(__file__).resolve().parent


# --- row-by-row check ----------------------------------------------------------------


def test_identical_rows_pass():
    rows = normalize([("1", "12.5", "CREATED"), ("2", "3.250", "CREATED")])
    assert compare(rows, dict(rows))["ok"] is True


def test_amounts_are_compared_as_decimals_not_text():
    assert normalize([("1", "12.5", "CREATED")]) == normalize([(1, Decimal("12.500"), "CREATED")])


def test_missing_extra_and_changed_rows_are_reported():
    source = normalize([("1", "1", "CREATED"), ("2", "2", "CREATED"), ("3", "3", "CREATED")])
    target = normalize([("1", "1", "CREATED"), ("3", "3.001", "CREATED"), ("4", "4", "CREATED")])
    result = compare(source, target)
    assert result["ok"] is False
    assert (result["missing"], result["extra"], result["changed"]) == (1, 1, 1)
    assert result["examples"] == {"missing": [2], "extra": [4], "changed": [3]}


def test_duckdb_rows_read_what_the_consumer_wrote(tmp_path):
    path = tmp_path / "bench.duckdb"
    conn = duckdb.connect(str(path))
    consumer.init_duckdb(conn)
    batch = [consumer.BufferedMessage(i, _insert_message(9_000_000 + i)) for i in range(3)]
    consumer.process_batch(
        conn, MagicMock(), "t", 0, batch, parquet_path=str(tmp_path / "s.parquet")
    )
    conn.close()

    rows = duckdb_rows(path, 9_000_000, 9_000_002)
    assert rows == {9_000_000 + i: ("12.500", "CREATED") for i in range(3)}
    assert duckdb_rows(path, 9_000_001, 9_000_001) == {9_000_001: ("12.500", "CREATED")}


# --- overload summary ----------------------------------------------------------------


def test_lag_that_drains_after_the_load_is_measured():
    samples = [
        {"t_s": t, "lag": lag, "rss_mb": 80.0 + t / 10}
        for t, lag in [(0, 0), (1, 40), (2, 90), (3, 120), (4, 60), (5, 0), (6, 0)]
    ]
    summary = summarize_overload(samples, load_ended_s=3.0)
    assert summary["max_lag"] == 120 and summary["max_lag_at_s"] == 3
    assert summary["lag_zero_at_s"] == 5
    assert summary["drain_after_load_s"] == 2.0
    assert (summary["rss_mb_min"], summary["rss_mb_max"]) == (80.0, 80.6)


def test_lag_that_never_drains_is_reported_as_none():
    samples = [{"t_s": t, "lag": 10 * t, "rss_mb": None} for t in range(5)]
    summary = summarize_overload(samples, load_ended_s=2.0)
    assert summary["lag_zero_at_s"] is None and summary["drain_after_load_s"] is None
    assert summary["rss_mb_max"] is None


def test_max_batch_time_multiplies_the_shared_rows_back():
    rows = [{"total_ms": 2.0, "batch_size": 100}] * 100 + [{"total_ms": 30.0, "batch_size": 1}]
    assert max_batch_ms(rows) == 200.0


# --- poll interval -------------------------------------------------------------------


def test_slow_work_is_warned_before_kafka_drops_the_consumer():
    limit_ms = consumer.MAX_POLL_INTERVAL_MS
    assert consumer.warn_if_slow(limit_ms / 1000 * 0.6, "test") is True
    assert consumer.warn_if_slow(limit_ms / 1000 * 0.4, "test") is False


def test_poll_interval_is_set_explicitly():
    assert consumer.MAX_POLL_INTERVAL_MS == 300_000


# --- memory probe --------------------------------------------------------------------


def test_memory_probe_reads_a_running_process():
    assert process_tree_rss_mb(os.getpid()) > 0


def test_psutil_is_pinned():
    assert "psutil==" in (ROOT / "requirements.txt").read_text(encoding="utf-8")
