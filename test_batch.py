"""Offline tests for micro-batching (v2.0.2): one transaction, one export and one Kafka
commit per batch, with the same guarantees as one message at a time."""
import csv
from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import pytest
from kafka.structs import OffsetAndMetadata, TopicPartition

import lakehouse_consumer as consumer
from test_bench import _insert_message

TOPIC = "dbserver1.public.bench_orders"
TP = TopicPartition(TOPIC, 0)


@pytest.fixture
def db_conn(tmp_path: Path):
    conn = duckdb.connect(str(tmp_path / "batch.duckdb"))
    consumer.init_duckdb(conn)
    try:
        yield conn
    finally:
        conn.close()


def _batch(*order_ids, start_offset=0, bad_at=None):
    msgs = []
    for i, order_id in enumerate(order_ids):
        value = b"{not json" if bad_at == i else _insert_message(order_id)
        msgs.append(consumer.BufferedMessage(start_offset + i, value, 1_700_000_000_000 + i))
    return msgs


def _orders(conn):
    return [r[0] for r in conn.execute("SELECT order_id FROM orders ORDER BY order_id").fetchall()]


def _committed(mock_consumer):
    return [c.args[0][TP].offset for c in mock_consumer.commit.call_args_list]


def test_batch_is_one_transaction_one_export_one_commit(db_conn, tmp_path, monkeypatch):
    exports = []
    real_export = consumer.export_parquet_atomic
    monkeypatch.setattr(consumer, "export_parquet_atomic",
                        lambda conn, path: exports.append(path) or real_export(conn, path))
    kafka = MagicMock()

    applied = consumer.process_batch(db_conn, kafka, TOPIC, 0, _batch(1, 2, 3),
                                     parquet_path=str(tmp_path / "s.parquet"))

    assert applied == 3
    assert _orders(db_conn) == [1, 2, 3]
    assert len(exports) == 1
    assert _committed(kafka) == [3]                       # last offset 2, plus one
    assert consumer.get_last_applied_offset(db_conn, TOPIC, 0) == 2


def test_bad_message_in_the_middle_falls_back_to_one_at_a_time(db_conn, tmp_path):
    kafka = MagicMock()
    applied = consumer.process_batch(db_conn, kafka, TOPIC, 0, _batch(1, 2, 3, 4, bad_at=2),
                                     parquet_path=str(tmp_path / "s.parquet"))

    assert applied == 4                                   # 3 applied + 1 dead-lettered
    assert _orders(db_conn) == [1, 2, 4]                  # nothing before or after is lost
    dead = db_conn.execute("SELECT kafka_offset FROM cdc_dead_letters").fetchall()
    assert dead == [(2,)]
    assert _committed(kafka)[-1] == 4
    assert consumer.get_last_applied_offset(db_conn, TOPIC, 0) == 3


def test_crash_after_duckdb_commit_does_not_apply_twice(db_conn, tmp_path):
    """DuckDB committed, the Kafka commit failed: Kafka redelivers the batch, and the
    offset check skips it, so no row is written twice."""
    failing = MagicMock()
    failing.commit.side_effect = consumer.KafkaError("broker gone")
    with pytest.raises(RuntimeError):
        consumer.process_batch(db_conn, failing, TOPIC, 0, _batch(1, 2, 3),
                               parquet_path=str(tmp_path / "s.parquet"))
    assert _orders(db_conn) == [1, 2, 3]

    kafka = MagicMock()
    applied = consumer.process_batch(db_conn, kafka, TOPIC, 0, _batch(1, 2, 3),
                                     parquet_path=str(tmp_path / "s.parquet"))
    assert applied == 0
    assert _orders(db_conn) == [1, 2, 3]
    assert db_conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 3
    assert _committed(kafka) == [3]


def test_partly_applied_batch_applies_only_the_rest(db_conn, tmp_path):
    kafka = MagicMock()
    consumer.process_batch(db_conn, kafka, TOPIC, 0, _batch(1, 2),
                           parquet_path=str(tmp_path / "s.parquet"))
    # Redelivery after a crash can overlap what was already applied.
    applied = consumer.process_batch(db_conn, kafka, TOPIC, 0, _batch(1, 2, 3, 4),
                                     parquet_path=str(tmp_path / "s.parquet"))
    assert applied == 2
    assert _orders(db_conn) == [1, 2, 3, 4]


def test_system_error_commits_nothing(db_conn, tmp_path, monkeypatch):
    def broken(conn, envelope):
        raise duckdb.IOException("disk full")
    monkeypatch.setattr(consumer, "_apply_mutation", broken)
    kafka = MagicMock()
    with pytest.raises(duckdb.IOException):
        consumer.process_batch(db_conn, kafka, TOPIC, 0, _batch(1, 2, 3),
                               parquet_path=str(tmp_path / "s.parquet"))
    assert _orders(db_conn) == []
    assert consumer.get_last_applied_offset(db_conn, TOPIC, 0) is None
    kafka.commit.assert_not_called()


def test_batch_rows_add_up_to_the_batch_time(db_conn, tmp_path):
    metrics = tmp_path / "metrics.csv"
    recorder = consumer.BenchRecorder(str(metrics))
    consumer.process_batch(db_conn, MagicMock(), TOPIC, 0, _batch(1, 2, 3, 4),
                           parquet_path=str(tmp_path / "s.parquet"), recorder=recorder)
    recorder.close()
    rows = list(csv.DictReader(metrics.open(encoding="utf-8")))
    assert [r["batch_size"] for r in rows] == ["4"] * 4
    assert [r["messages_applied"] for r in rows] == ["1", "2", "3", "4"]
    assert rows[0]["source_ts_ms"] == "1700000000000"
    assert len({r["export_ms"] for r in rows}) == 1        # the batch's export, shared


@pytest.mark.parametrize("buffered, age_s, expected", [
    (0, 99.0, False),       # nothing to flush
    (100, 0.0, True),       # full
    (99, 0.5, False),       # neither full nor old enough
    (1, 1.0, True),         # quiet stream: the time rule closes it
])
def test_should_flush(buffered, age_s, expected):
    assert consumer.should_flush(buffered, age_s, max_messages=100, max_wait_s=1.0) is expected


def test_batching_is_on_by_default_since_v2_0_4():
    assert (consumer.DEFAULT_BATCH_MAX_MESSAGES, consumer.DEFAULT_BATCH_MAX_WAIT_MS) == (100, 1000)


class _StopLoop(Exception):
    pass


class FakeKafka:
    """poll() hands out prepared record sets, then empty polls, then stops the loop."""

    def __init__(self, polls, empty_polls_before_stop=5):
        self.polls = list(polls)
        self.empty_left = empty_polls_before_stop
        self.commits = []

    def poll(self, timeout_ms):
        if self.polls:
            return self.polls.pop(0)
        if self.empty_left == 0:
            raise _StopLoop
        self.empty_left -= 1
        import time
        time.sleep(timeout_ms / 1000)
        return {}

    def commit(self, offsets):
        self.commits.append(offsets[TP].offset)


class _Msg:
    def __init__(self, offset, value):
        self.offset, self.value, self.timestamp = offset, value, None


def test_loop_flushes_full_batches_and_the_quiet_rest(db_conn, tmp_path):
    first = [_Msg(i, _insert_message(100 + i)) for i in range(250)]
    kafka = FakeKafka([{TP: first}])
    with pytest.raises(_StopLoop):
        consumer._run_batched(kafka, db_conn, str(tmp_path / "s.parquet"),
                              str(tmp_path / "dl.parquet"), None,
                              max_messages=100, max_wait_s=0.05, poll_timeout_ms=1000)
    assert db_conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 250
    # two full batches at once, then the last 50 when the time rule closes them
    assert kafka.commits == [100, 200, 250]
