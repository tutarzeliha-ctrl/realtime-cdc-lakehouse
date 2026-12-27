"""Offline tests for the v2.0.1 benchmark tooling: the consumer's opt-in timing hook,
the summaries, and the separate bench table. No Kafka, PostgreSQL or Docker needed."""

import base64
import csv
import json
import re
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import pytest

import lakehouse_consumer as consumer
from bench.stats import (
    export_by_table_size,
    percentile,
    read_metrics,
    summarize_drain,
    summarize_latency,
)

ROOT = Path(__file__).resolve().parent
BENCH_TOPIC = "dbserver1.public.bench_orders"


def _amount_b64(val: str) -> str:
    scaled = int(Decimal(val) * 1000)
    raw = scaled.to_bytes(max(1, (scaled.bit_length() + 8) // 8), "big", signed=True)
    return base64.b64encode(raw).decode("ascii")


def _insert_message(order_id: int, source_ts_ms: int = 1_700_000_000_000) -> bytes:
    payload = {
        "op": "c",
        "ts_ms": source_ts_ms + 5,
        "source": {"ts_ms": source_ts_ms, "table": "bench_orders"},
        "before": None,
        "after": {
            "order_id": order_id,
            "customer_name": f"Bench {order_id}",
            "amount": _amount_b64("12.500"),
            "status": "CREATED",
            "created_at": "2026-12-14T20:00:00Z",
        },
    }
    return json.dumps({"payload": payload}).encode("utf-8")


@pytest.fixture
def db_conn(tmp_path: Path):
    conn = duckdb.connect(str(tmp_path / "bench.duckdb"))
    consumer.init_duckdb(conn)
    try:
        yield conn
    finally:
        conn.close()


# --- the opt-in hook in the consumer -----------------------------------------------


def test_recorder_writes_one_row_per_applied_message(db_conn, tmp_path: Path):
    metrics = tmp_path / "metrics.csv"
    recorder = consumer.BenchRecorder(str(metrics))
    for offset, order_id in enumerate([9_000_000, 9_000_001]):
        consumer.process_single_message(
            conn=db_conn,
            consumer=MagicMock(),
            topic=BENCH_TOPIC,
            partition_id=0,
            offset=offset,
            raw_value=_insert_message(order_id),
            parquet_path=str(tmp_path / "bench.parquet"),
            kafka_timestamp_ms=1_700_000_000_050,
            recorder=recorder,
        )
    recorder.close()

    rows = list(csv.DictReader(metrics.open(encoding="utf-8")))
    assert [r["offset"] for r in rows] == ["0", "1"]
    assert [r["messages_applied"] for r in rows] == ["1", "2"]
    assert rows[0]["source_ts_ms"] == "1700000000000"
    assert rows[0]["kafka_ts_ms"] == "1700000000050"
    for r in rows:
        steps = float(r["db_ms"]) + float(r["export_ms"]) + float(r["commit_ms"])
        assert float(r["total_ms"]) == pytest.approx(steps, abs=0.01)


def test_skipped_replay_is_not_recorded(db_conn, tmp_path: Path):
    metrics = tmp_path / "metrics.csv"
    recorder = consumer.BenchRecorder(str(metrics))
    kwargs = dict(
        conn=db_conn,
        consumer=MagicMock(),
        topic=BENCH_TOPIC,
        partition_id=0,
        offset=0,
        raw_value=_insert_message(9_000_000),
        parquet_path=str(tmp_path / "bench.parquet"),
        recorder=recorder,
    )
    assert consumer.process_single_message(**kwargs) is True
    assert consumer.process_single_message(**kwargs) is False  # replay, skipped
    recorder.close()
    assert len(list(csv.DictReader(metrics.open(encoding="utf-8")))) == 1


def test_recorder_appends_without_a_second_header(tmp_path: Path):
    metrics = tmp_path / "metrics.csv"
    for _ in range(2):
        r = consumer.BenchRecorder(str(metrics))
        r.record(
            offset=0,
            source_ts_ms=None,
            kafka_ts_ms=None,
            db_s=0.001,
            export_s=0.002,
            commit_s=0.003,
        )
        r.close()
    lines = metrics.read_text(encoding="utf-8").splitlines()
    assert lines[0].startswith("offset,") and len(lines) == 3


def test_without_a_recorder_nothing_is_written(db_conn, tmp_path: Path):
    consumer.process_single_message(
        conn=db_conn,
        consumer=MagicMock(),
        topic=BENCH_TOPIC,
        partition_id=0,
        offset=0,
        raw_value=_insert_message(9_000_000),
        parquet_path=str(tmp_path / "bench.parquet"),
    )
    assert not list(tmp_path.glob("*.csv"))


# --- summaries ---------------------------------------------------------------------


def test_percentile_nearest_rank():
    values = list(range(1, 101))
    assert percentile(values, 50) == 50
    assert percentile(values, 95) == 95
    assert percentile(values, 99) == 99
    assert percentile([], 50) is None


def _rows(n: int, step_ms: int = 100):
    return [
        {
            "offset": i,
            "messages_applied": i + 1,
            "source_ts_ms": 1000 + i * step_ms,
            "kafka_ts_ms": None,
            "done_ts_ms": 1000 + i * step_ms + 40,
            "db_ms": 2.0,
            "export_ms": 30.0 + i,
            "commit_ms": 8.0,
            "total_ms": 40.0 + i,
        }
        for i in range(n)
    ]


def test_drain_throughput_counts_from_first_to_last_message():
    summary = summarize_drain(_rows(11, step_ms=100))  # 10 intervals over 1 s
    assert summary["messages"] == 11
    assert summary["duration_s"] == 1.0
    assert summary["throughput_msg_per_s"] == 10.0
    assert summary["share_of_time"]["export"] > summary["share_of_time"]["db"]


def test_export_time_is_grouped_by_table_size():
    groups = export_by_table_size(_rows(2500), bucket=1000)
    assert [(g["rows_from"], g["rows_to"]) for g in groups] == [
        (1, 1000),
        (1001, 2000),
        (2001, 2500),
    ]
    assert groups[0]["export_ms_p50"] < groups[2]["export_ms_p50"]


def test_latency_reports_negative_values_instead_of_hiding_them():
    rows = _rows(5)
    rows[0]["done_ts_ms"] = rows[0]["source_ts_ms"] - 3  # host clock behind PostgreSQL
    summary = summarize_latency(rows, from_offset=0)
    assert summary["negative_latencies"] == 1
    assert summary["e2e_latency_ms"]["count"] == 5


def test_latency_ignores_messages_before_the_run(tmp_path: Path):
    path = tmp_path / "metrics.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(consumer.BENCH_METRICS_COLUMNS)
        writer.writerow([0, 1, "", "", 5000, 1, 2, 3, 6])  # warm-up, no source ts
        writer.writerow([1, 2, 1000, 1010, 1080, 1, 2, 3, 6])
    summary = summarize_latency(read_metrics(path), from_offset=1)
    assert summary["messages"] == 1
    assert summary["e2e_latency_ms"]["p50"] == 80


# --- the bench table stays separate from orders --------------------------------------


def test_bench_table_is_captured_to_its_own_topic():
    config = json.loads((ROOT / "postgres-connector.json").read_text(encoding="utf-8"))["config"]
    captured = [t.strip() for t in config["table.include.list"].split(",")]
    assert {"public.orders", "public.debezium_heartbeat", "public.bench_orders"} <= set(captured)
    assert consumer.DEFAULT_TOPIC == "dbserver1.public.orders"


def test_init_sql_creates_the_bench_table_with_full_replica_identity():
    init_sql = (ROOT / "init.sql").read_text(encoding="utf-8")
    assert re.search(r"CREATE TABLE IF NOT EXISTS\s+public\.bench_orders", init_sql, re.IGNORECASE)
    assert re.search(
        r"ALTER TABLE\s+public\.bench_orders\s+REPLICA IDENTITY FULL", init_sql, re.IGNORECASE
    )


def test_normal_runs_still_start_from_the_earliest_offset():
    assert consumer.DEFAULT_AUTO_OFFSET_RESET == "earliest"
