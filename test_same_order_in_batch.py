"""Offline tests: the same order changes more than once inside one micro-batch.

Batching (on by default since v2.0.4) closes a batch at 100 messages or 1 second, so a
payment and a shipment a few seconds apart can land in the same batch. The batch is one
DuckDB transaction, and the result must be the same as applying the messages one at a
time: one row per order, and the last change in Kafka order wins.
"""

import base64
import json
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import pytest
from kafka.structs import TopicPartition

import lakehouse_consumer as consumer

TOPIC = consumer.DEFAULT_TOPIC
TP = TopicPartition(TOPIC, 0)
CREATED_AT = "2026-12-26T10:00:00Z"


def _amount_b64(val: str) -> str:
    scaled = int(Decimal(val) * 1000)
    raw = scaled.to_bytes(max(1, (scaled.bit_length() + 8) // 8), "big", signed=True)
    return base64.b64encode(raw).decode("ascii")


def _message(op: str, order_id: int, status: str, ts_ms: int) -> bytes:
    payload = {
        "op": op,
        "ts_ms": ts_ms,
        "source": {"ts_ms": ts_ms - 5, "table": "orders"},
        "before": None if op == "c" else {"order_id": order_id},
        "after": {
            "order_id": order_id,
            "customer_name": f"Customer {order_id}",
            "amount": _amount_b64("250.000"),
            "status": status,
            "created_at": CREATED_AT,
        },
    }
    return json.dumps({"payload": payload}).encode("utf-8")


def _batch(*events, start_offset=0):
    """events: (op, order_id, status, ts_ms) in Kafka order."""
    return [
        consumer.BufferedMessage(start_offset + i, _message(*event), event[3])
        for i, event in enumerate(events)
    ]


def _rows(conn, order_id):
    return conn.execute(
        "SELECT status, updated_at, created_at, is_deleted FROM orders WHERE order_id = ?",
        [order_id],
    ).fetchall()


def _committed(mock_consumer):
    return [c.args[0][TP].offset for c in mock_consumer.commit.call_args_list]


@pytest.fixture
def db_conn(tmp_path: Path):
    conn = duckdb.connect(str(tmp_path / "same_order.duckdb"))
    consumer.init_duckdb(conn)
    try:
        yield conn
    finally:
        conn.close()


def test_paid_then_shipped_in_one_batch_leaves_one_shipped_row(db_conn, tmp_path):
    parquet = str(tmp_path / "orders.parquet")
    kafka = MagicMock()

    # Batch 1: order 501 is created.
    consumer.process_batch(
        db_conn, kafka, TOPIC, 0, _batch(("c", 501, "CREATED", 1_000)), parquet_path=parquet
    )

    # Batch 2: paid and shipped seconds apart, with another order in between.
    applied = consumer.process_batch(
        db_conn,
        kafka,
        TOPIC,
        0,
        _batch(
            ("u", 501, "PAID", 2_000),
            ("c", 502, "CREATED", 2_500),
            ("u", 501, "SHIPPED", 3_000),
            start_offset=1,
        ),
        parquet_path=parquet,
    )

    assert applied == 3
    # One row for 501, the last change wins, created_at is kept from the insert.
    assert _rows(db_conn, 501) == [("SHIPPED", "3000", CREATED_AT, False)]
    assert _rows(db_conn, 502) == [("CREATED", "2500", CREATED_AT, False)]
    # The exported snapshot says the same.
    assert duckdb.sql(
        f"SELECT order_id, status FROM read_parquet('{parquet}') ORDER BY order_id"
    ).fetchall() == [(501, "SHIPPED"), (502, "CREATED")]
    # Kafka is told once per batch, and the second commit covers all three messages.
    assert _committed(kafka) == [1, 4]
    assert consumer.get_last_applied_offset(db_conn, TOPIC, 0) == 3


def test_created_paid_and_shipped_all_in_one_batch(db_conn, tmp_path):
    kafka = MagicMock()

    applied = consumer.process_batch(
        db_conn,
        kafka,
        TOPIC,
        0,
        _batch(
            ("c", 601, "CREATED", 1_000),
            ("u", 601, "PAID", 1_400),
            ("u", 601, "SHIPPED", 1_800),
        ),
        parquet_path=str(tmp_path / "orders.parquet"),
    )

    assert applied == 3
    assert _rows(db_conn, 601) == [("SHIPPED", "1800", CREATED_AT, False)]
    assert db_conn.execute("SELECT count(*) FROM orders").fetchone()[0] == 1
    assert _committed(kafka) == [3]
